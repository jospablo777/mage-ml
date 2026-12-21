"""
An older MageML refuses a metadata database that a newer one upgraded.

L-298: 0.9.6 started on a database 0.9.7 had migrated. alembic raised "Can't locate revision
identified by ...", the start printed the traceback and went on, and `mage run` did not look:
the older code then ran on a schema it did not know, where a column or an enum value added
later can fail its writes. The server, the scheduler, the commands that migrate and `mage run`
now stop with what to do: start the newer MageML again, or restore the database from the
backup taken before the upgrade.

The revisions this MageML knows are the names of its migration files (each starts with its
revision, checked by test_newer_database.py), read without importing alembic: `mage run`
checks at every start.
"""
import os
from functools import lru_cache
from typing import FrozenSet, List

import sqlalchemy

VERSIONS = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'migrations', 'versions')


class NewerDatabase(RuntimeError):
    """The metadata database is at a revision this MageML does not have."""


@lru_cache(maxsize=1)
def known_revisions() -> FrozenSet[str]:
    return frozenset(
        name.split('_', 1)[0] for name in os.listdir(VERSIONS)
        if name.endswith('.py') and '_' in name and not name.startswith('__')
    )


def unknown_revisions(connection) -> List[str]:
    """The database's revisions this MageML does not have; none for a new database."""
    if not sqlalchemy.inspect(connection).has_table('alembic_version'):
        return []
    found = connection.execute(sqlalchemy.text('SELECT version_num FROM alembic_version'))
    return sorted(rev for (rev,) in found if rev not in known_revisions())


def message(revisions: List[str]) -> str:
    from mage_ai.server.constants import VERSION

    return (
        f'The metadata database was upgraded by a newer MageML: it is at revision '
        f'{", ".join(revisions)}, which MageML {VERSION} does not have. Start the newer '
        'MageML, or restore the database from the backup taken before the upgrade; an older '
        'MageML can fail on the columns and values a newer one added.'
    )


def refuse_newer(connection) -> None:
    """Raises NewerDatabase when the database is at a revision this MageML does not have."""
    revisions = unknown_revisions(connection)
    if revisions:
        raise NewerDatabase(message(revisions))


def refuse_newer_metadata_database() -> None:
    """refuse_newer on MageML's metadata database, with a connection of its own."""
    from mage_ai.orchestration import db

    with db.engine.connect() as connection:
        refuse_newer(connection)
