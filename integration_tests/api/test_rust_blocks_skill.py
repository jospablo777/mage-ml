"""
The Rust blocks of mageml-rust-blocks' idioms reference, as printed: they compile, pass
through a pipeline, and give the values the reference's logic implies. A snippet that only
looked right would teach every agent the same compile error.
"""
import json
import re
import shutil
from pathlib import Path

import pytest

REFERENCE = (Path(__file__).resolve().parents[2] / '.agents' / 'skills' / 'mageml-rust-blocks'
             / 'references' / 'idioms.md')

EXPORT = '''
import json


@data_exporter
def export_risk(scored, **kwargs):
    # A Rust block's table reaches a Python block as Polars.
    rows = scored.to_dicts() if hasattr(scored, 'to_dicts') else scored.to_dict('records')
    with open(kwargs['out'], 'w') as file:
        json.dump([[row['order_id'], row['customer'], row['risk']] for row in rows], file)
'''


def rust_blocks():
    return re.findall(r'^```rust\n(.*?)^```', REFERENCE.read_text(), re.S | re.M)


def test_the_idiom_blocks_compile_and_run(mage_project, tmp_path):
    from integration_tests.mage_runner import run_pipeline
    from integration_tests.postgres.test_sql_block_matrix import build

    if shutil.which('cargo') is None:
        pytest.skip('Rust is not installed')
    loader, transformer = rust_blocks()[:2]
    assert 'fn load_data' in loader and 'fn transform' in transformer
    out = tmp_path / 'risk.json'
    pipeline = build(mage_project, [
        dict(uuid='idiom_orders', type='data_loader', language='rust', code=loader),
        dict(uuid='idiom_risk', type='transformer', language='rust', code=transformer,
             upstream=['idiom_orders']),
        dict(uuid='idiom_export', type='data_exporter', code=EXPORT, upstream=['idiom_risk']),
    ])
    run_pipeline(pipeline, day='2026-01-31', out=str(out))

    rows = json.loads(out.read_text().replace('NaN', 'null'))
    assert [row[:2] for row in rows] == [[1, 'ana'], [2, 'luis'], [3, 'ana']]
    # The first order of a customer scores 1; a null amount stays null; the second order
    # is its amount over what the customer ordered before.
    assert rows[0][2] == 1.0
    assert rows[1][2] is None
    assert rows[2][2] == pytest.approx(7.25 / 20.5)
