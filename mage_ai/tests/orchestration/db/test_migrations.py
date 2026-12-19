"""
MageML's migrations on SQLite: each steps down and up from the head, the schema at the head
matches the models, and the longest statuses are saved. The same checks run on PostgreSQL and
SQL Server in integration_tests (I-903).
"""
import tempfile
import unittest
from pathlib import Path

from mage_ai.tests.orchestration.db.migration_fixtures import (
    RELEASE_HEADS,
    alembic_config,
    differences_at_head,
    save_long_statuses,
    step_every_migration,
    upgrade_with_rows,
)


class MigrationsTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.url = f'sqlite:///{Path(self.folder.name) / "mage.db"}'

    def tearDown(self):
        self.folder.cleanup()

    def test_every_migration_steps_down_and_up(self):
        step_every_migration(alembic_config(self.url))

    def test_the_schema_at_the_head_matches_the_models(self):
        self.assertEqual(differences_at_head(self.url), [])

    def test_the_longest_statuses_are_saved(self):
        differences_at_head(self.url)
        save_long_statuses(self.url)

    def test_a_database_of_each_release_upgrades_with_its_rows(self):
        # A user upgrading from a release keeps users, triggers and runs; the schema at the
        # head then matches the models as on a new install.
        for release, revision in RELEASE_HEADS.items():
            with self.subTest(release=release):
                url = f'sqlite:///{Path(self.folder.name) / f"mage-{release}.db"}'
                upgrade_with_rows(url, revision)
                self.assertEqual(differences_at_head(url), [])

    def test_an_upgrade_from_0_9_5_marks_no_trigger_as_read_from_code(self):
        """6cfa697ff217 (L-255): an upgraded database's triggers are not known to come from
        triggers.yaml (in_code NULL), so no sync pauses one until a file names it."""
        from alembic import command
        from sqlalchemy import create_engine, text

        url = f'sqlite:///{Path(self.folder.name) / "mage-0.9.5.db"}'
        upgrade_with_rows(url, RELEASE_HEADS['0.9.5'])
        command.upgrade(alembic_config(url), 'head')
        engine = create_engine(url)
        try:
            with engine.connect() as connection:
                rows = connection.execute(text(
                    'SELECT name, status, in_code FROM pipeline_schedule')).all()
        finally:
            engine.dispose()
        self.assertTrue(rows)
        self.assertEqual({row.in_code for row in rows}, {None})
