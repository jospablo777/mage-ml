"""
The SQL Server source and destination signed in as a contained database user with a
password, the way to connect to Azure SQL without Azure AD (Microsoft Entra): the roles
docs/data-integrations/{sources,destinations}/mssql.mdx name are enough. Microsoft's engine
only (SQL Server, Azure SQL Edge, where a login's user stands in); Babelfish has no
contained databases.
"""
import uuid

import pytest

from integration_tests.mssql.test_singer import (
    RECORDS,
    catalog_of,
    execute,
    lines,
    records,
    rows,
    run,
)

PASSWORD = 'Contained_pw_8231!'


@pytest.fixture
def contained(mssql_settings):
    import pymssql

    admin = pymssql.connect(
        server=mssql_settings['host'], port=str(mssql_settings['port']),
        user=mssql_settings['user'], password=mssql_settings['password'],
        database='master', autocommit=True,
    )
    if 'Babelfish' in rows(admin, 'SELECT @@VERSION')[0][0]:
        admin.close()
        pytest.skip('Babelfish has no contained databases')
    database = f'it_contained_{uuid.uuid4().hex[:8]}'
    user = f'mageml_{uuid.uuid4().hex[:6]}'
    try:
        execute(admin, "EXEC sp_configure 'contained database authentication', 1",
                'RECONFIGURE')
        contained = True
    except pymssql.OperationalError:
        # Azure SQL Edge can't: a server login's user, with the same roles, signs in the same
        # way (a password over TDS) and has the same permissions.
        contained = False
    execute(admin, f'CREATE DATABASE {database}'
            + (' CONTAINMENT = PARTIAL' if contained else ''))
    if not contained:
        execute(admin, f"CREATE LOGIN {user} WITH PASSWORD = '{PASSWORD}'")
    execute(
        admin,
        f'USE {database}',
        (f"CREATE USER {user} WITH PASSWORD = '{PASSWORD}'" if contained
         else f'CREATE USER {user} FOR LOGIN {user}'),
        f'ALTER ROLE db_datareader ADD MEMBER {user}',
        f'ALTER ROLE db_datawriter ADD MEMBER {user}',
        f'ALTER ROLE db_ddladmin ADD MEMBER {user}',
        'USE master',
    )
    yield database, user, admin
    execute(
        admin,
        f'ALTER DATABASE {database} SET SINGLE_USER WITH ROLLBACK IMMEDIATE',
        f'DROP DATABASE {database}',
        *([] if contained else [f'DROP LOGIN {user}']),
    )
    admin.close()


def test_a_contained_user_writes_and_reads(mssql_settings, contained, tmp_path):
    database, user, admin = contained
    config = dict(host=mssql_settings['host'], port=mssql_settings['port'], database=database,
                  username=user, password=PASSWORD, schema='dbo', encrypt=False)

    upsert = dict(unique_constraints=['id'], unique_conflict_method='UPDATE')
    for _ in range(2):
        written = run('destination', dict(config, table='items'), [],
                      input_text=lines(RECORDS, **upsert))
        assert written.returncode == 0, written.stdout[-3000:] + written.stderr[-3000:]
    assert rows(admin, f'SELECT COUNT(*) FROM {database}.dbo.items') == [(2,)]

    _, catalog = catalog_of(config, ['items'], tmp_path)
    read = records(run('source', config, ['--catalog', catalog]))
    assert sorted(r['id'] for r in read) == [1, 2]
