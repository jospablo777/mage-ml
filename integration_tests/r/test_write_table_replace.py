"""
mageml's write_table replace on PostgreSQL (RPostgres, which loads by COPY) and MySQL
(RMariaDB): the table's rows are deleted and the frame's inserted in one transaction
(I-1081), so a replace whose insert fails keeps the old rows. A driver that committed on
its own inside dbWriteTable would leave an empty or half-written table; this checks it with
the drivers of the R test environment.
"""
import os
import subprocess
import uuid

import pytest

from mage_ai.data_preparation.models.block.r.runtime import MAGEML_DIRECTORY

SCRIPT = r'''
install.packages('{package}', repos = NULL, type = 'source', lib = '{library}', quiet = TRUE)
library(mageml, lib.loc = '{library}')
state <- mageml:::state
state$io_config <- list(default = list({settings}))
connection <- mageml::db_connect('{database}')
DBI::dbExecute(connection, 'CREATE TABLE {table} (id INTEGER, amount DECIMAL(10, 2) NOT NULL)')
DBI::dbExecute(connection, 'INSERT INTO {table} VALUES (1, 1.50), (2, 2.50), (3, 3.50)')
DBI::dbDisconnect(connection)
frame <- data.frame(id = 1:1000, amount = c(rep(9.99, 999), NA))
failed <- tryCatch({{
  mageml::write_table(frame, '{table}', database = '{database}')
  FALSE
}}, error = function(e) {{
  cat('ERROR:', conditionMessage(e), '\n')
  TRUE
}})
connection <- mageml::db_connect('{database}')
rows <- DBI::dbGetQuery(connection, 'SELECT id, amount FROM {table} ORDER BY id')
DBI::dbExecute(connection, 'DROP TABLE {table}')
DBI::dbDisconnect(connection)
cat('FAILED:', failed, '\n')
cat('ROWS:', paste(rows$id, format(rows$amount, nsmall = 2), sep = '=', collapse = ' '), '\n')
'''


def settings_of(database, request):
    if database == 'postgres':
        s = request.getfixturevalue('postgres_settings')
        return dict(POSTGRES_HOST=s['host'], POSTGRES_PORT=s['port'],
                    POSTGRES_DBNAME=s['dbname'], POSTGRES_USER=s['user'],
                    POSTGRES_PASSWORD=s['password'])
    s = request.getfixturevalue('mysql_settings')
    return dict(MYSQL_HOST=s['host'], MYSQL_PORT=str(s['port']),
                MYSQL_DATABASE=request.getfixturevalue('mysql_database'),
                MYSQL_USER=s['user'], MYSQL_PASSWORD=s['password'])


@pytest.mark.parametrize('database', ['postgres', 'mysql'])
def test_a_replace_that_fails_keeps_the_old_rows(database, request, r_library, tmp_path):
    settings = ', '.join(f"{key} = '{value}'" for key, value
                         in settings_of(database, request).items())
    library = tmp_path / 'library'
    library.mkdir()
    table = f'r_replace_{uuid.uuid4().hex[:8]}'
    code = SCRIPT.format(package=MAGEML_DIRECTORY, library=library, settings=settings,
                         database=database, table=table)
    result = subprocess.run(
        ['Rscript', '--vanilla', '-e',
         f".libPaths(c('{library}', '{r_library}'), include.site = FALSE)\n{code}"],
        capture_output=True, text=True, timeout=600, env={**os.environ, 'TZ': 'UTC'},
    )
    output = result.stdout + result.stderr
    assert result.returncode == 0, output[-4000:]
    # The insert failed on its last row (NA into NOT NULL), and the database said why.
    assert 'FAILED: TRUE' in output, output[-4000:]
    assert ('null value' in output) or ('cannot be null' in output), output[-4000:]
    assert 'ROWS: 1=1.50 2=2.50 3=3.50' in output, output[-4000:]
