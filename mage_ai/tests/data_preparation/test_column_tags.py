"""
Column tags (column_tags.py, GOVERNANCE.md): tags on dataset columns in datasets.yaml,
carried to the blocks downstream by column name, masked for users whose role a tag does not
allow; log lines redacted by pattern; personal columns suggested from names and values.
"""
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import polars as pl
import yaml

from mage_ai.data_preparation import column_tags, datasets
from mage_ai.data_preparation.column_tags import MASK, TagError
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_user


class ColumnTagsTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.addCleanup(lambda: Path(self.repo_path, datasets.FILE).unlink(missing_ok=True))
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        uuid = self.pipeline.uuid
        load = Block.create(f'{uuid}_load', 'data_loader', self.repo_path, pipeline=self.pipeline)
        clean = Block.create(f'{uuid}_clean', 'transformer', self.repo_path,
                             pipeline=self.pipeline, upstream_block_uuids=[load.uuid])
        Block.create(f'{uuid}_other', 'data_loader', self.repo_path, pipeline=self.pipeline)
        self.load, self.clean, self.other = load.uuid, clean.uuid, f'{uuid}_other'
        Role.create_default_roles()
        self.viewer = create_user(roles_new=[Role.get_role('Viewer')])
        self.editor = create_user(roles_new=[Role.get_role('Editor')])
        self.admin = create_user(roles_new=[Role.get_role('Admin')])

    def tag(self, columns, tags=None):
        if tags is not None:
            Path(self.repo_path, datasets.FILE).write_text(yaml.safe_dump(dict(tags=tags)))
        datasets.register(self.repo_path, dict(
            id='customers', pipeline=self.pipeline.uuid, block=self.load, columns=columns))

    def masked(self, user, block=None):
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True):
            return column_tags.masked_columns(self.repo_path, self.pipeline.uuid,
                                              block or self.load, user)

    def test_tags_are_checked_when_a_dataset_is_registered(self):
        with self.assertRaisesRegex(datasets.DatasetError, 'unknown tags secret'):
            self.tag(dict(email=['secret']))
        with self.assertRaisesRegex(datasets.DatasetError, 'maps column names'):
            self.tag(['email'])
        self.tag(dict(email='pii', phone=['pii', 'pii'], plain=[]))
        (entry,) = datasets.load(self.repo_path)
        self.assertEqual(entry['columns'], dict(email=['pii'], phone=['pii']))

    def test_declared_tags_and_their_readers(self):
        self.assertEqual(column_tags.definitions(self.repo_path)['pii']['readers'], 'editor')
        self.tag(dict(salary=['finance']), tags=dict(finance=dict(readers='admin'),
                                                     pii=dict(readers='owner')))
        found = column_tags.definitions(self.repo_path)
        self.assertEqual((found['finance']['readers'], found['pii']['readers']),
                         ('admin', 'owner'))
        for tags, message in ((dict(Finance={}), 'lowercase'),
                              (dict(finance=dict(readers='boss')), 'readers is one of'),
                              (['pii'], 'mapping of tag names')):
            with self.subTest(tags=tags):
                Path(self.repo_path, datasets.FILE).write_text(yaml.safe_dump(dict(tags=tags)))
                with self.assertRaisesRegex(TagError, message):
                    column_tags.definitions(self.repo_path)

    def test_viewers_see_pii_masked_and_editors_do_not(self):
        self.tag(dict(email=['pii']))
        self.assertEqual(self.masked(self.viewer), {'email'})
        self.assertEqual(self.masked(self.editor), set())
        self.assertEqual(self.masked(self.admin), set())

    def test_tags_follow_the_columns_downstream_by_name(self):
        self.tag(dict(email=['pii'], phone=['pii']))
        self.assertEqual(self.masked(self.viewer, self.clean), {'email', 'phone'})
        # A block not downstream of the tagged one masks nothing.
        self.assertEqual(self.masked(self.viewer, self.other), set())

    def test_tags_follow_renames_and_expressions_in_sql_blocks(self):
        # By name only, `email AS contact` lost the tag and showed (I-935).
        self.tag(dict(email=['pii']))
        uuid = self.pipeline.uuid
        sql = Block.create(f'{uuid}_select', 'transformer', self.repo_path,
                           language='sql', pipeline=self.pipeline,
                           upstream_block_uuids=[self.load],
                           configuration=dict(data_provider='postgres'))
        Path(sql.file_path).write_text(
            'WITH people AS (SELECT email, country FROM {{ df_1 }})\n'
            'SELECT email AS contact, lower(email) AS key, country,\n'
            "       '{{ variables('region') }}' AS region\n"
            'FROM people\n'
            'UNION ALL SELECT email, email, country, NULL FROM {{ df_1 }}\n'
        )
        after = Block.create(f'{uuid}_after', 'transformer', self.repo_path,
                             pipeline=Pipeline.get(uuid, repo_path=self.repo_path),
                             upstream_block_uuids=[sql.uuid])
        self.assertEqual(self.masked(self.viewer, sql.uuid), {'email', 'contact', 'key'})
        # Carried on by name from the SQL block, as from any block.
        self.assertEqual(self.masked(self.viewer, after.uuid), {'email', 'contact', 'key'})
        self.assertEqual(self.masked(self.editor, sql.uuid), set())
        # A query that does not parse keeps the tags carried by name.
        Path(sql.file_path).write_text('SELECT email AS contact FROM {{ df_1 }} WHERE (')
        self.assertIn('email', self.masked(self.viewer, sql.uuid))

    def store(self, block_uuid, frame):
        self.pipeline.variable_manager.add_variable(
            self.pipeline.uuid, block_uuid, 'output_0', frame)

    def test_tags_follow_a_rename_in_a_python_block_by_its_values(self):
        # df.rename(columns={'email': 'contact'}) in a Python block lost the tag (by name only).
        self.tag(dict(email=['pii']))
        emails = ['a@x.com', 'b@y.org', None]
        self.store(self.load, pd.DataFrame(dict(email=emails, country=['MX', 'CR', 'US'])))
        self.store(self.clean, pd.DataFrame(dict(
            contact=emails,
            lowered=[e.upper() if e else None for e in emails],
            country=['MX', 'CR', 'US'],
        )))
        column_tags._equal_columns.cache_clear()
        column_tags._columns_that_look_personal.cache_clear()
        masked = self.masked(self.viewer, self.clean)
        self.assertIn('contact', masked)
        # A transformed copy is masked by its look below a pii column (G6); an unrelated
        # column is not.
        self.assertIn('lowered', masked)
        self.assertNotIn('country', masked)
        self.assertEqual(self.masked(self.editor, self.clean), set())

    def test_a_derived_copy_that_looks_personal_is_masked_below_pii(self):
        # df['email'].str.lower() and a phone formatted again kept no tag (G6).
        self.tag(dict(email=['pii']))
        self.store(self.load, pd.DataFrame(dict(email=['Ana@X.com', 'Bo@Y.org', 'c@z.net'])))
        self.store(self.clean, pd.DataFrame(dict(
            email_lower=['ana@x.com', 'bo@y.org', 'c@z.net'],
            phone=['+506 8888 1234', '+1 555 123 4567', None],
            # One value of four looks like an email: under the share, so shown.
            note=['call later', 'ok', 'write to a@b.com', 'done'][:3],
            amount=[1, 2, 3],
        )))
        column_tags._columns_that_look_personal.cache_clear()
        masked = self.masked(self.viewer, self.clean)
        self.assertEqual(masked & {'email_lower', 'phone'}, {'email_lower', 'phone'})
        self.assertNotIn('note', masked)
        self.assertNotIn('amount', masked)
        self.assertEqual(self.masked(self.editor, self.clean), set())

    def test_a_pipeline_run_only_by_its_schedule_is_checked_on_its_runs_outputs(self):
        # The checks read the editor's outputs only; a scheduled pipeline has none, and its
        # runs' outputs, which viewers read, showed renamed and derived copies (G6).
        self.tag(dict(email=['pii']))
        emails = ['ana@x.com', 'bo@y.org']
        for partition in ('7/20261207T010000', '7/20261208T010000'):
            self.pipeline.variable_manager.add_variable(
                self.pipeline.uuid, self.load, 'output_0',
                pd.DataFrame(dict(email=emails)), partition=partition)
            self.pipeline.variable_manager.add_variable(
                self.pipeline.uuid, self.clean, 'output_0',
                pd.DataFrame(dict(contact=emails, key=[e.upper() for e in emails],
                                  n=[1, 2])), partition=partition)
        column_tags._equal_columns.cache_clear()
        column_tags._columns_that_look_personal.cache_clear()
        self.assertEqual(column_tags._newest_run_partition(self.pipeline, self.clean),
                         '7/20261208T010000')
        masked = self.masked(self.viewer, self.clean)
        self.assertEqual(masked & {'contact', 'key', 'n'}, {'contact', 'key'})

    def test_a_column_reviewed_as_public_is_not_masked_for_its_look(self):
        self.tag(dict(email=['pii']))
        datasets.register(self.repo_path, dict(
            id='cleaned', pipeline=self.pipeline.uuid, block=self.clean,
            columns=dict(support_address=['public'])))
        self.store(self.load, pd.DataFrame(dict(email=['ana@x.com'])))
        self.store(self.clean, pd.DataFrame(dict(support_address=['help@shop.example'],
                                                 copy=['ana@x.com'])))
        column_tags._columns_that_look_personal.cache_clear()
        masked = self.masked(self.viewer, self.clean)
        self.assertNotIn('support_address', masked)
        self.assertIn('copy', masked)

    def test_nothing_is_masked_for_its_look_without_pii_upstream(self):
        # Emails in a pipeline without personal data tags are not this rule's business.
        self.tag(dict(country=['finance']), tags=dict(finance=dict(readers='admin')))
        self.store(self.load, pd.DataFrame(dict(country=['CR'])))
        self.store(self.clean, pd.DataFrame(dict(contact=['ana@x.com'])))
        column_tags._columns_that_look_personal.cache_clear()
        with patch.object(column_tags, '_columns_that_look_personal',
                          side_effect=AssertionError('read the data')):
            self.assertNotIn('contact', self.masked(self.viewer, self.clean))

    def test_no_data_is_read_when_no_tagged_column_is_missing_by_name(self):
        self.tag(dict(email=['pii']))
        self.store(self.load, pd.DataFrame(dict(email=['a@x.com'])))
        self.store(self.clean, pd.DataFrame(dict(email=['a@x.com'], n=[1])))
        column_tags._equal_columns.cache_clear()
        with patch.object(column_tags, '_equal_columns',
                          side_effect=AssertionError('read the data')):
            self.assertEqual(self.masked(self.viewer, self.clean), {'email'})

    def test_a_tag_for_admins_hides_columns_from_editors_too(self):
        self.tag(dict(salary=['finance'], email=['pii']),
                 tags=dict(finance=dict(readers='admin')))
        self.assertEqual(self.masked(self.viewer), {'salary', 'email'})
        self.assertEqual(self.masked(self.editor), {'salary'})
        self.assertEqual(self.masked(self.admin), set())
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True):
            self.assertEqual(column_tags.hidden_tags_in_pipeline(
                self.repo_path, self.pipeline.uuid, self.editor), {'finance'})
            self.assertEqual(column_tags.hidden_tags_in_pipeline(
                self.repo_path, 'another_pipeline', self.viewer), set())


class MaskingTest(DBTestCase):
    def test_rows_and_frames(self):
        rows = [['ana@example.com', 10], [None, 20]]
        self.assertEqual(column_tags.mask_rows(['email', 'n'], rows, {'email'}),
                         [[MASK, 10], [None, 20]])
        self.assertIs(column_tags.mask_rows(['email'], rows, set()), rows)

        frame = pd.DataFrame({'email': ['ana@example.com', None], 'n': [1, 2]})
        masked = column_tags.mask_frame(frame, {'email'})
        self.assertEqual(masked['email'].tolist(), [MASK, None])
        # The frame itself is left as it was.
        self.assertEqual(frame['email'].iloc[0], 'ana@example.com')
        self.assertTrue(pd.isna(frame['email'].iloc[1]))
        polars = column_tags.mask_frame(pl.from_pandas(frame), {'email', 'n'})
        self.assertEqual(polars['email'].to_list(), [MASK, None])
        self.assertEqual(polars['n'].to_list(), [MASK, MASK])

    def test_log_lines_lose_what_looks_personal_and_keep_the_rest(self):
        cases = [
            ('mail to ana.p@example.co.cr failed', 'mail to *** failed'),
            ('call +506 8888 1234 or (555) 123-4567', 'call *** or ***'),
            ('card 4111 1111 1111 1111, ssn 123-45-6789', 'card ***, ssn ***'),
            ('at 2026-12-06 15:37:15, 1,234,567 rows in 12.5 s', None),
            ('ts 1796572237123 and 1796570171.40342, uuid 334faf2ef2a943bc9ea2cb6b7791bab1',
             None),
            ('not a card 4111111111111112, version 1.68.0, port 6789', None),
        ]
        for text, expected in cases:
            with self.subTest(text=text):
                self.assertEqual(column_tags.redact_text(text), expected or text)

    def test_suggestions_from_names_and_values(self):
        columns = ['customer_email', 'contact', 'amount', 'card', 'notes']
        rows = [
            ['a@x.com', 'b@example.com', 1, '4111 1111 1111 1111', 'fine'],
            ['c@x.com', 'd@example.com', 2, '5500 0000 0000 0004', 'call me'],
            ['e@x.com', 'f@example.com', 3, '3782 822463 10005', 'ok'],
        ]
        found = column_tags.suggest(columns, rows)
        self.assertEqual(found['customer_email'], 'its name')
        self.assertEqual(found['contact'], 'its values look like emails')
        self.assertIn('card', found)
        self.assertNotIn('amount', found)
        self.assertNotIn('notes', found)
        self.assertEqual(column_tags.suggest(['contact'], [['a@x.com']]), {})
