"""
Files to PostgreSQL exactly once (the object_storage source, delivery: exactly_once): CSV
files land in a folder while the engine is killed (SIGKILL) three times, into a table without
a unique constraint, so a row written twice would be a second row. The table ends with each
line once, and mageml_stream_positions with the position after the last file's last row.
"""
import csv
import json
import os
import textwrap
import uuid
from pathlib import Path

from integration_tests.exported_services import (
    RunningService,
    export_service,
    stream_service_binary,
)
from integration_tests.kafka.test_stream_conformance import wait_for

FILES = 150
ROWS_PER_FILE = 500
TOTAL = FILES * ROWS_PER_FILE
KILLS = 3


def make_pipeline(project, landing: Path, schema: str):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    name = f'files_pg_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING, repo_path=project)

    def add(suffix, kind, code, upstream=()):
        block = Block.create(f'{name}_{suffix}', kind, project, language='yaml')
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('landing', 'data_loader', f'''
        connector_type: object_storage
        url: file://{landing}
        pattern: "*.csv"
        settle_seconds: 0
        poll_seconds: 0.2
        file_column: source_file
        delivery: exactly_once
    ''')
    add('rows', 'data_exporter', f'''
        connector_type: postgres
        database: "{{{{ env_var('MAGE_TEST_POSTGRES_DBNAME') }}}}"
        host: "{{{{ env_var('MAGE_TEST_POSTGRES_HOST') }}}}"
        password: "{{{{ env_var('MAGE_TEST_POSTGRES_PASSWORD') }}}}"
        port: "{{{{ env_var('MAGE_TEST_POSTGRES_PORT') }}}}"
        username: "{{{{ env_var('MAGE_TEST_POSTGRES_USER') }}}}"
        schema: {schema}
        table: lines
    ''', [source])
    return pipeline


def land(landing: Path, number: int) -> None:
    """One CSV file of ROWS_PER_FILE lines, renamed into place once written."""
    path = landing / f'part-{number:04d}.csv'
    partial = landing / f'.part-{number:04d}.tmp'
    with open(partial, 'w', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(['id', 'amount', 'note'])
        for row in range(ROWS_PER_FILE):
            line = number * ROWS_PER_FILE + row
            writer.writerow([line, f'{line * 0.25:.2f}', f'line, "{line}"'])
    os.replace(partial, path)
    # Files are read by their time: keep each file's distinct.
    stamp = 1_700_000_000 + number
    os.utime(path, (stamp, stamp))


def kept(pg, schema, stream) -> int:
    """Lines written by the committed position: 0 before any commit."""
    with pg.cursor() as cursor:
        cursor.execute('SELECT to_regclass(%s)', (f'{schema}.mageml_stream_positions',))
        if cursor.fetchone()[0] is None:
            pg.rollback()
            return 0
        cursor.execute(
            f'SELECT next_offset FROM {schema}.mageml_stream_positions WHERE stream = %s',
            (stream,),
        )
        found = cursor.fetchone()
    pg.rollback()
    # A row whose position is not set yet holds nothing either.
    if not found or found[0] is None:
        return 0
    file, row = int(found[0]) >> 32, int(found[0]) & 0xFFFFFFFF
    return file * ROWS_PER_FILE + row


def test_each_line_is_one_row_through_killed_engines(mage_project, pg, schema, tmp_path):
    landing = tmp_path / 'landing'
    landing.mkdir()
    for number in range(FILES // 2):
        land(landing, number)
    pipeline = make_pipeline(mage_project, landing, schema)
    service = None
    try:
        directory = export_service(mage_project, pipeline.uuid, tmp_path / 'service')
        manifest = json.loads((directory / 'service.json').read_text())
        stream = manifest['pipelines'][0]['stream']
        assert stream['delivery'] == 'exactly_once'
        assert stream['source']['kind'] == 'object_storage'
        binary = stream_service_binary()
        reached = 0
        # Each kill's count: the stream can finish between the count and the kill on a fast
        # machine, so the test asks that kills landed mid-stream, not that the last did.
        counts = []
        for kill in range(KILLS):
            service = RunningService(binary, directory, tmp_path / 'data')
            service.start()
            # Files keep landing while the engine reads, and between its lives.
            if kill == 1:
                for number in range(FILES // 2, FILES):
                    land(landing, number)
            # Killed once it kept anything new: one commit can keep 8,000 to 24,000 rows, so
            # waiting for 4,000 more let the stream finish before the second kill.
            wait_for(lambda reached=reached: kept(pg, schema, pipeline.uuid) > reached,
                     timeout=180)
            service.process.kill()
            service.process.wait()
            reached = kept(pg, schema, pipeline.uuid)
            counts.append(reached)
            print(f'killed {kill + 1}: {reached} of {TOTAL} kept')
        service = RunningService(binary, directory, tmp_path / 'data')
        service.start()
        wait_for(lambda: kept(pg, schema, pipeline.uuid) == TOTAL, timeout=300)

        with pg.cursor() as cursor:
            cursor.execute(
                f'SELECT count(*), count(DISTINCT id), min(id), max(id), '
                f'count(DISTINCT source_file) FROM {schema}.lines'
            )
            rows, distinct, low, high, files = cursor.fetchone()
            cursor.execute(f'SELECT amount, note FROM {schema}.lines WHERE id = 1234')
            amount, note = cursor.fetchone()
        pg.rollback()

        mid_stream = sum(1 for count in counts if count < TOTAL)
        assert mid_stream >= 2, f'only {mid_stream} kills came before the stream kept all: {counts}'
        assert (distinct, low, high) == (TOTAL, 0, TOTAL - 1), 'a line was lost'
        assert rows == TOTAL, f'{rows - TOTAL} lines written twice'
        assert files == FILES
        # CSV types come from the file: the amount is a number, the quoted note text.
        assert float(amount) == 308.5
        assert note == 'line, "1234"'
    except AssertionError:
        if service and service.log.is_file():
            print(service.log.read_text()[-6000:])
        raise
    finally:
        if service and service.process and service.process.poll() is None:
            service.stop()
        pipeline.delete()
