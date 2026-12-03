"""
docs/guides/streaming/tutorials/files-to-delta-rescued.mdx as written: the page's blocks and
files, taken from the page, run as an exported stream on the engine into a Delta table in a
folder; the table the page prints is the table the stream made, its rescued data included.
"""
import json
import re
import subprocess
import uuid
from pathlib import Path

import pytest

from integration_tests.exported_services import (
    RunningService,
    export_service,
    stream_service_binary,
)
from integration_tests.kafka.test_stream_conformance import wait_for

PAGE = (Path(__file__).resolve().parents[2] / 'docs' / 'guides' / 'streaming' / 'tutorials'
        / 'files-to-delta-rescued.mdx')


def blocks(text):
    """The code blocks whose fence names a file: {name: code}."""
    return {name: code + '\n' for name, code in
            re.findall(r'```(?:yaml|python) (\w+\.\w+)\n(.*?)\n```', text, re.DOTALL)}


def landing_commands(text, file):
    return next(code for code in re.findall(r'```bash\n(.*?)\n```', text, re.DOTALL)
                if file in code)


def printed_table(text):
    return re.search(r'```text\n(.*?)\n```', text, re.DOTALL).group(1)


@pytest.mark.timeout(600)
def test_the_tutorial_runs_as_written(mage_project, tmp_path, monkeypatch):
    pytest.importorskip('deltalake')
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    text = PAGE.read_text()
    code = blocks(text)
    assert set(code) == {'landing.yaml', 'orders.yaml', 'check.py'}
    work = tmp_path / 'lake_demo'
    (work / 'landing').mkdir(parents=True)
    (work / 'lake').mkdir()
    env = dict(LANDING_URL=f'file://{work}/landing', LAKE_URL=f'file://{work}/lake')
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    name = f'landed_orders_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.STREAMING,
                               repo_path=mage_project)
    loader = Block.create(f'{name}_landing', 'data_loader', mage_project, language='yaml')
    Path(loader.file_path).write_text(code['landing.yaml'])
    pipeline.add_block(loader)
    exporter = Block.create(f'{name}_orders', 'data_exporter', mage_project, language='yaml')
    Path(exporter.file_path).write_text(code['orders.yaml'])
    pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])

    subprocess.run(['bash', '-c', landing_commands(text, 'orders-1.csv')], cwd=work, check=True)
    directory = export_service(mage_project, pipeline.uuid, tmp_path / 'service')
    service = RunningService(stream_service_binary(), directory, tmp_path / 'data', **env)
    service.start()
    try:
        from deltalake import DeltaTable

        def rows():
            try:
                return len(DeltaTable(str(work / 'lake' / 'orders')).to_pandas())
            except Exception:
                return 0

        wait_for(lambda: rows() == 2, timeout=180)
        subprocess.run(['bash', '-c', landing_commands(text, 'orders-2.csv')], cwd=work,
                       check=True)
        wait_for(lambda: rows() == 4, timeout=180)
    finally:
        service.stop()
        pipeline.delete()

    printed = subprocess.run(
        [str(Path(__import__('sys').executable)), '-c', code['check.py']],
        cwd=work, capture_output=True, text=True, check=True,
    ).stdout.rstrip('\n')
    assert printed == printed_table(text), printed
    orders = DeltaTable(str(work / 'lake' / 'orders')).to_pandas().set_index('order_id')
    assert json.loads(orders.loc[3, '_rescued_data']) == {'amount': '12,5', 'note': 'late'}
