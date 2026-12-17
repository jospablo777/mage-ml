"""
The batches of one run of an INCREMENTAL stream (PostgreSQL to PostgreSQL, run by Mage, three
rows a batch) read each row of the table once while the table changes. Each batch after the
first read its slice at an OFFSET: a row updated after its batch was read moved to the end, the
rows after it moved up one, and the row at the next boundary was read by no batch, while the
run's bookmark went past it, so no later run read it either.
"""
from integration_tests.mage_runner import run_integration_pipeline
from integration_tests.postgres.test_integration_incremental import build
from integration_tests.postgres.test_sql_block_matrix import query


def make_tables(pg, schema, rows):
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.src (id integer PRIMARY KEY, name text, '
                       'updated_at timestamptz)')
        cursor.executemany(f'INSERT INTO {schema}.src VALUES (%s, %s, %s)', rows)
        cursor.execute(f'CREATE TABLE {schema}.dst (id integer PRIMARY KEY, name text, '
                       'updated_at timestamptz)')
    pg.commit()


def hourly(ids):
    return [(n, f'row {n}', f'2024-01-01 {n:02d}:00:00+00') for n in ids]


def ids(pg, schema):
    return [row[0] for row in query(pg, f'SELECT id FROM {schema}.dst ORDER BY id')]


def test_a_row_updated_between_batches_moves_no_other_row_out(
    mage_project, pg, postgres_settings, schema, tmp_path,
):
    make_tables(pg, schema, hourly(range(1, 10)))
    with pg.cursor() as cursor:
        # When the first batch's rows are written, row 2 is updated: it moves to the end of
        # the order, after the batch that read it.
        cursor.execute(f'CREATE TABLE {schema}.moved (done boolean)')
        cursor.execute(f"""
            CREATE FUNCTION {schema}.move_row() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              IF NOT EXISTS (SELECT 1 FROM {schema}.moved) THEN
                INSERT INTO {schema}.moved VALUES (true);
                UPDATE {schema}.src SET updated_at = timestamptz '2030-01-01' WHERE id = 2;
              END IF;
              RETURN NULL;
            END $$""")
        cursor.execute(f'CREATE TRIGGER move_row AFTER INSERT ON {schema}.dst '
                       f'FOR EACH STATEMENT EXECUTE FUNCTION {schema}.move_row()')
    pg.commit()
    pipeline = build(mage_project, postgres_settings, schema, tmp_path)

    run_integration_pipeline(pipeline)

    assert query(pg, f'SELECT count(*) FROM {schema}.moved') == [(1,)]
    assert ids(pg, schema) == list(range(1, 10))
    assert query(pg, f"SELECT updated_at = '2030-01-01' FROM {schema}.dst WHERE id = 2") == [
        (True,)]


def test_rows_without_a_replication_key_value_are_read_once(
    mage_project, pg, postgres_settings, schema, tmp_path,
):
    # PostgreSQL orders nulls last: they follow every row with a value.
    make_tables(pg, schema, hourly(range(1, 6)) + [(n, f'row {n}', None) for n in range(6, 11)])
    pipeline = build(mage_project, postgres_settings, schema, tmp_path)

    run_integration_pipeline(pipeline)

    assert ids(pg, schema) == list(range(1, 11))


def test_more_rows_of_one_replication_key_value_than_a_batch_are_read_once(
    mage_project, pg, postgres_settings, schema, tmp_path,
):
    same = '2024-01-01 00:00:00+00'
    make_tables(pg, schema, [(n, f'row {n}', same) for n in range(1, 9)] + hourly([9, 10]))
    pipeline = build(mage_project, postgres_settings, schema, tmp_path)

    run_integration_pipeline(pipeline)

    assert ids(pg, schema) == list(range(1, 11))
