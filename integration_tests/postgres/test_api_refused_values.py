"""
Values PostgreSQL refuses in an API write are a 400, and the session stays usable for the next
request (Linux campaign, L-127): each answered 500 with the statement's traceback.
"""
import json
import os
import subprocess
import sys
import textwrap

from integration_tests.postgres.test_migrations import _alembic, database  # noqa: F401

WRITES = textwrap.dedent('''
    import asyncio, json
    from mage_ai.api.operations import constants
    from mage_ai.api.operations.base import BaseOperation
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.models.oauth import Role, User

    db_connection.start_session()
    owner = User(_owner=True)
    role = Role.create(name='campaign_role')

    async def write(resource, member, action=constants.CREATE, pk=None):
        response = await BaseOperation(
            action=action, payload={resource[:-1]: member}, pk=pk, resource=resource,
            user=owner,
        ).execute()
        error = response.get('error') or {}
        return [error.get('code'), error.get('message', '')]

    async def main():
        found = {}
        cases = [
            ('tags', dict(name='a\\x00b')),
            ('tags', dict(name='a' * 1000)),
            ('permissions', dict(entity='project', access='x', role_id=role.id)),
            ('permissions', dict(entity='project', access=2 ** 63, role_id=role.id)),
            ('permissions', dict(entity='project', access=dict(a=1), role_id=role.id)),
            ('permissions', dict(entity='project', access=1, role_id=999999)),
        ]
        for number, (resource, member) in enumerate(cases):
            found[f'{number} {resource}'] = await write(resource, member)
        # The session is not left in a failed transaction: the next write goes through.
        found['after'] = await write('tags', dict(name='after_the_refusals'))
        print(json.dumps(found))

    asyncio.run(main())
''')


def test_refused_values_are_400_and_the_session_goes_on(database, tmp_path):  # noqa: F811
    _alembic(database, 'upgrade', 'head')
    environment = dict(os.environ, MAGE_DATABASE_CONNECTION_URL=database,
                       MAGE_REPO_PATH=str(tmp_path), ENV='')
    environment.pop('REDIS_URL', None)
    done = subprocess.run([sys.executable, '-c', WRITES], env=environment, text=True,
                          capture_output=True, timeout=300)
    assert done.returncode == 0, done.stderr[-3000:]
    found = json.loads(done.stdout.strip().splitlines()[-1])
    after = found.pop('after')
    assert after[0] is None, after
    for case, (code, message) in found.items():
        assert code == 400, (case, code, message)
        assert 'DETAIL' not in message and 'INSERT' not in message, (case, message)
