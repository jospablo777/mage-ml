"""
A Rust block's hard output values (Q0, OUTPUT_ROBUSTNESS.md "Left"): structs, decimals at
full precision, categoricals, Int128, lists, dates, durations, binary and an all-null
column, returned by a Rust loader as one Polars frame. The editor's preview shows it, and
the Python block after it receives the same values.
"""
import datetime as dt
import decimal

import pytest

from integration_tests.mage_runner import execute_pipeline
from integration_tests.postgres.test_sql_block_matrix import build, error_of, output

LOAD = '''
use mage::prelude::*;

fn load_data(_vars: Vars) -> Result<DataFrame> {
    let x = Series::new("x".into(), &[Some(1.5f64), None, Some(-2.0)]);
    let tag = Series::new("tag".into(), &[Some("a"), Some("b"), None]);
    let point = StructChunked::from_series("point".into(), 3, [x, tag].iter())?.into_series();
    let amount = Series::new(
        "amount".into(),
        &[Some("12345678901234567890.123456789"), None, Some("-0.000000001")],
    )
    .cast(&DataType::Decimal(38, 9))?;
    let city = Series::new("city".into(), &["north", "south", "north"])
        .cast(&DataType::from_categories(Categories::global()))?;
    let big = Series::new("big".into(), &[i128::MAX, 0, i128::MIN]);
    let tags = Series::new(
        "tags".into(),
        &[
            Series::new("".into(), &["a", "b"]),
            Series::new("".into(), Vec::<&str>::new()),
            Series::new("".into(), &["c"]),
        ],
    );
    let day = Series::new("day".into(), &[19_000i32, 0, -1]).cast(&DataType::Date)?;
    let span = Series::new("span".into(), &[1_500_000i64, 0, -1])
        .cast(&DataType::Duration(TimeUnit::Microseconds))?;
    let raw = Series::new("raw".into(), &[&b"\\x00\\xff"[..], &b""[..], &b"abc"[..]]);
    let nothing = Series::full_null("nothing".into(), 3, &DataType::Null);
    Ok(DataFrame::new_infer_height(
        [point, amount, city, big, tags, day, span, raw, nothing]
            .into_iter()
            .map(Column::from)
            .collect(),
    )?)
}
'''

PASS_ON = '''
@transformer
def keep(rows, *args, **kwargs):
    return rows
'''


@pytest.mark.timeout(1800)
def test_a_rust_blocks_hard_values_are_shown_and_arrive_as_returned(mage_project):
    from mage_ai.data_preparation.models.pipeline import Pipeline

    pipeline_uuid = build(mage_project, [
        dict(uuid='load', type='data_loader', language='rust', code=LOAD),
        dict(uuid='keep', type='transformer', code=PASS_ON, upstream=['load']),
    ])
    run = execute_pipeline(pipeline_uuid)
    assert run.status.value == 'completed', error_of(run)

    for name in ('load', 'keep'):
        frame = output(pipeline_uuid, run, name)
        rows = frame.to_dicts()
        assert len(rows) == 3, name
        assert rows[0]['point'] == {'x': 1.5, 'tag': 'a'}, name
        assert rows[2]['point'] == {'x': -2.0, 'tag': None}, name
        assert rows[0]['amount'] == decimal.Decimal('12345678901234567890.123456789'), name
        assert rows[1]['amount'] is None, name
        assert rows[2]['amount'] == decimal.Decimal('-0.000000001'), name
        assert [r['city'] for r in rows] == ['north', 'south', 'north'], name
        assert [r['big'] for r in rows] == [2**127 - 1, 0, -(2**127)], name
        assert [r['tags'] for r in rows] == [['a', 'b'], [], ['c']], name
        assert [r['day'] for r in rows] == [
            dt.date(2022, 1, 8), dt.date(1970, 1, 1), dt.date(1969, 12, 31)], name
        assert [r['span'] for r in rows] == [
            dt.timedelta(seconds=1.5), dt.timedelta(0), dt.timedelta(microseconds=-1)], name
        assert [r['raw'] for r in rows] == [b'\x00\xff', b'', b'abc'], name
        assert [r['nothing'] for r in rows] == [None, None, None], name

    # The editor's preview of both blocks.
    pipeline = Pipeline.get(pipeline_uuid)
    for block in pipeline.blocks_by_uuid.values():
        shown = block.get_outputs(execution_partition=run.execution_partition,
                                  sample_count=10)
        text = str(shown)
        assert shown, block.uuid
        assert 'could not be shown' not in text, shown
        # Exact in the browser too: decimals and integers past 2**53 as text (I-993).
        rows = shown[0]['sample_data']['rows']
        assert rows[0][1] == '12345678901234567890.123456789', rows
        assert rows[0][3] == str(2**127 - 1), rows
        assert rows[1][3] == 0, rows
