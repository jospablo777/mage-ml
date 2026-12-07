"""
The data_shares API (the Shares page): shares with their tables and recipients, a token made
and shown once, revoked; admins and owners only, since a token grants data.
"""
import asyncio
import json
from pathlib import Path
from unittest.mock import patch

from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.data_preparation import sharing
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_user

SHARES = '''
shares:
  - name: partners
    tables:
      - dataset: customer_sales
        schema: sales
        name: customers
    recipients: [acme, globex]
'''


class DataSharesApiTest(DBTestCase):
    def setUp(self):
        super().setUp()
        path = Path(self.repo_path, sharing.FILE)
        before = path.read_text() if path.exists() else None
        path.write_text(SHARES)
        self.addCleanup(lambda: path.write_text(before) if before is not None
                        else path.unlink(missing_ok=True))
        state = Path(self.repo_path, '.mage', 'sharing', 'tokens.json')
        self.addCleanup(lambda: state.unlink(missing_ok=True))
        for target in ('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION',
                       'mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION'):
            patcher = patch(target, True)
            patcher.start()
            self.addCleanup(patcher.stop)
        Role.create_default_roles()
        self.admin = create_user(roles_new=[Role.get_role('Admin')])
        self.editor = create_user(roles_new=[Role.get_role('Editor')])

    def call(self, user, **kwargs):
        return asyncio.run(BaseOperation(user=user, **kwargs).execute())

    def test_admins_list_make_and_revoke_tokens(self):
        listed = self.call(self.admin, action=OperationType.LIST, resource='data_shares')
        self.assertNotIn('error', listed, listed.get('error'))
        (share,) = listed['data_shares']
        self.assertEqual(share['name'], 'partners')
        self.assertEqual(share['tables'][0]['dataset'], 'customer_sales')
        # Not published yet: no version, and why.
        self.assertIsNone(share['tables'][0]['version'])
        self.assertTrue(share['tables'][0]['problem'])
        self.assertEqual([(r['name'], r['tokens']) for r in share['recipients']],
                         [('acme', 0), ('globex', 0)])

        made = self.call(self.admin, action=OperationType.UPDATE, resource='data_shares',
                         pk='partners', payload=dict(data_share=dict(
                             action='token', recipient='acme', days=30,
                             endpoint='https://data.example.com/delta-sharing')))
        self.assertNotIn('error', made, made.get('error'))
        profile = made['data_share']['result']['profile']
        self.assertEqual(profile['endpoint'], 'https://data.example.com/delta-sharing')
        token = profile['bearerToken']
        self.assertEqual(sharing.recipient_of(self.repo_path, f'Bearer {token}')['recipient'],
                         'acme')

        # The token is shown once: never in a listing.
        listed = self.call(self.admin, action=OperationType.LIST, resource='data_shares')
        self.assertNotIn(token, json.dumps(listed))
        recipients = {r['name']: r for r in listed['data_shares'][0]['recipients']}
        self.assertEqual(recipients['acme']['tokens'], 1)
        self.assertTrue(recipients['acme']['expires'])

        revoked = self.call(self.admin, action=OperationType.UPDATE, resource='data_shares',
                            pk='partners', payload=dict(data_share=dict(
                                action='revoke', recipient='acme')))
        self.assertEqual(revoked['data_share']['result']['revoked'], 1)
        with self.assertRaises(sharing.SharingError):
            sharing.recipient_of(self.repo_path, f'Bearer {token}')

    def test_mistakes_are_refused_readably(self):
        for payload, message in (
            (dict(action='token', recipient='initech'), 'not a recipient'),
            (dict(action='delete', recipient='acme'), 'action is token or revoke'),
            (dict(action='token', recipient='acme', endpoint='ftp://x'), 'endpoint'),
            (dict(action='token', recipient='acme', days=0), 'at least a day'),
        ):
            with self.subTest(payload=payload):
                answer = self.call(self.admin, action=OperationType.UPDATE,
                                   resource='data_shares', pk='partners',
                                   payload=dict(data_share=payload))
                self.assertEqual(answer['error']['code'], 400, answer)
                self.assertIn(message, answer['error']['message'])
        missing = self.call(self.admin, action=OperationType.DETAIL, resource='data_shares',
                            pk='nope')
        self.assertEqual(missing['error']['code'], 404)

    def test_editors_and_viewers_cannot_see_or_change_shares(self):
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        for user in (self.editor, viewer):
            with self.subTest(user=user.username):
                listed = self.call(user, action=OperationType.LIST, resource='data_shares')
                self.assertEqual(listed['error']['code'], 403)
                made = self.call(user, action=OperationType.UPDATE, resource='data_shares',
                                 pk='partners', payload=dict(data_share=dict(
                                     action='token', recipient='acme')))
                self.assertEqual(made['error']['code'], 403)
