"""
The evaluation tasks for MageML's agent skills (scripts/agents/eval/run.py): each one sets up
a project, gives an agent a prompt, and grades the result with commands, never with
judgment. A task's reference solution is what a correct agent would leave; the harness
checks that the grader fails on the set-up project and passes on the reference before it
grades any agent.
"""
import json
import os
import subprocess
import sys
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, List, Tuple

PROJECT = 'shop'


def mage(root: Path, *args: str, check: bool = False) -> subprocess.CompletedProcess:
    """A mage command in the task's folder, with its own data folder and database."""
    env = dict(
        os.environ,
        MAGE_DATA_DIR=str(root / '.data'),
        MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{root / "mage.db"}',
        DISABLE_AUTO_BROWSER_OPEN='1',
    )
    env.pop('MAGE_REPO_PATH', None)
    done = subprocess.run(
        # The launcher, as `mage` runs: some commands are answered by the Rust front end.
        [sys.executable, '-m', 'mage_ai.cli.launch', *args], cwd=root, env=env,
        capture_output=True, text=True, timeout=600,
    )
    if check and done.returncode != 0:
        raise RuntimeError(f'mage {" ".join(args)} failed:\n{done.stdout}\n{done.stderr}')
    return done


def write(root: Path, relative: str, text: str) -> None:
    path = root / PROJECT / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(text).lstrip())


def pipeline(root: Path, uuid: str, blocks: List[Tuple[str, str, str, List[str]]]) -> None:
    """A pipeline's metadata.yaml: blocks as (uuid, type, language, upstream uuids)."""
    lines = ['blocks:']
    for block_uuid, block_type, language, upstream in blocks:
        downstream = [b[0] for b in blocks if block_uuid in b[3]]
        lines += [f'- uuid: {block_uuid}', f'  type: {block_type}', f'  language: {language}',
                  f'  upstream_blocks: {json.dumps(upstream)}',
                  f'  downstream_blocks: {json.dumps(downstream)}']
    lines += [f'name: {uuid}', 'type: python', f'uuid: {uuid}']
    write(root, f'pipelines/{uuid}/metadata.yaml', '\n'.join(lines) + '\n')
    write(root, f'pipelines/{uuid}/__init__.py', '')


def output(root: Path, pipeline_uuid: str, block_uuid: str, rows: int = 1000) -> dict:
    """The block's stored output from the last run, as mage outputs show --json gives it."""
    done = mage(root, 'outputs', 'show', PROJECT, pipeline_uuid, block_uuid,
                '--rows', str(rows), '--json')
    if done.returncode != 0:
        raise AssertionError(f'no stored output of {block_uuid}: {done.stdout}{done.stderr}')
    return json.loads(done.stdout)


def base(root: Path) -> None:
    """A MageML project with the retail sample data: every task starts from it."""
    mage(root, 'init', PROJECT, check=True)
    mage(root, 'examples', 'retail', PROJECT, check=True)


LOAD_ORDERS = '''
    import polars as pl


    @data_loader
    def load_orders(*args, **kwargs):
        return pl.read_parquet('data/shop/orders.parquet')
'''

DAILY_REVENUE = '''
    import polars as pl

    RATES = {'USD': 1.0, 'EUR': 1.08, 'CRC': 0.0019}


    @transformer
    def daily_revenue(orders, *args, **kwargs):
        return (
            orders.unique()
            .filter(pl.col('status') == 'completed')
            .with_columns(
                day=pl.col('ordered_at').dt.date(),
                amount_usd=pl.col('amount') * pl.col('currency').replace_strict(RATES),
            )
            .group_by('day')
            .agg(orders=pl.len(), revenue_usd=pl.col('amount_usd').sum().round(2))
            .sort('day')
        )
'''


@dataclass
class Task:
    id: str
    skills: List[str]
    prompt: str
    setup: Callable[[Path], None]
    reference: Callable[[Path], None]
    grade: Callable[[Path], None]  # raises AssertionError with what is wrong


# ---- build a pipeline -----------------------------------------------------------------

def _build_reference(root: Path) -> None:
    write(root, 'data_loaders/load_orders.py', LOAD_ORDERS)
    write(root, 'transformers/daily_revenue.py', DAILY_REVENUE)
    pipeline(root, 'daily_revenue', [
        ('load_orders', 'data_loader', 'python', []),
        ('daily_revenue', 'transformer', 'python', ['load_orders']),
    ])


def _build_grade(root: Path) -> None:
    validated = mage(root, 'pipelines', 'validate', PROJECT, 'daily_revenue')
    assert validated.returncode == 0, f'invalid pipeline: {validated.stdout}{validated.stderr}'
    run = mage(root, 'run', PROJECT, 'daily_revenue')
    assert run.returncode == 0, f'the run failed: {run.stdout[-2000:]}{run.stderr[-2000:]}'
    shown = output(root, 'daily_revenue', 'daily_revenue', rows=400)
    assert shown.get('rows') == 365, f"expected 365 days, got {shown.get('rows')}"
    first = shown['head'][0]
    assert str(first['day']).startswith('2024-07-01'), f'first day: {first}'
    assert first['orders'] == 82, f'orders on 2024-07-01: {first}'
    assert abs(float(first['revenue_usd']) - 5770.18) < 0.01, f'revenue on 2024-07-01: {first}'


BUILD = Task(
    id='build_daily_revenue',
    skills=['mageml-build-pipeline', 'mageml-transform-data'],
    prompt=(
        'In the MageML project shop, build a pipeline named daily_revenue with a data loader '
        'block load_orders that reads shop/data/shop/orders.parquet and a transformer block '
        'daily_revenue that outputs one row per day with columns day, orders (completed '
        'orders) and revenue_usd (their amount in USD, rounded to cents). The file repeats '
        'some rows: count each order once. Rates to USD: USD 1.0, EUR 1.08, CRC 0.0019. Run '
        'it with mage run.'
    ),
    setup=base,
    reference=_build_reference,
    grade=_build_grade,
)


# ---- fix a failing run ------------------------------------------------------------------

def _debug_setup(root: Path) -> None:
    base(root)
    _build_reference(root)
    # The bug: a column name that is not in the data.
    write(root, 'transformers/daily_revenue.py',
          DAILY_REVENUE.replace("pl.col('amount') *", "pl.col('amount_total') *"))


DEBUG = Task(
    id='debug_failing_run',
    skills=['mageml-debug-run'],
    prompt=(
        'In the MageML project shop, mage run shop daily_revenue fails. Find why, fix it '
        'without changing what the pipeline computes, and show that it runs.'
    ),
    setup=_debug_setup,
    reference=_build_reference,
    grade=_build_grade,
)


# ---- add a test that guards a key --------------------------------------------------------

def _test_setup(root: Path) -> None:
    base(root)
    write(root, 'data_loaders/load_orders.py', LOAD_ORDERS)
    pipeline(root, 'orders', [('load_orders', 'data_loader', 'python', [])])


def _test_reference(root: Path) -> None:
    write(root, 'data_loaders/load_orders.py', LOAD_ORDERS + '''

    @test
    def test_order_ids_are_unique(output, *args):
        repeated = output['order_id'].is_duplicated().sum()
        assert repeated == 0, f'{repeated} rows repeat an order_id'
    ''')


def _test_grade(root: Path) -> None:
    # The sample data repeats orders: the new test must fail the run and say so.
    run = mage(root, 'run', PROJECT, 'orders')
    text = run.stdout + run.stderr
    assert run.returncode != 0, 'the run passed: no test caught the repeated order ids'
    assert 'order_id' in text, f'the failure does not name order_id: {text[-1500:]}'


TEST = Task(
    id='test_unique_key',
    skills=['mageml-test-pipeline', 'mageml-python-blocks'],
    prompt=(
        'In the MageML project shop, the pipeline orders loads orders in the block '
        'load_orders. Add a test to that block that fails the run when an order_id appears '
        'more than once, with a message that says how many. Do not change what the block '
        'returns. Run the pipeline and report what the test found.'
    ),
    setup=_test_setup,
    reference=_test_reference,
    grade=_test_grade,
)


# ---- a run variable -----------------------------------------------------------------------

def _variable_setup(root: Path) -> None:
    base(root)
    _build_reference(root)


def _variable_reference(root: Path) -> None:
    write(root, 'transformers/daily_revenue.py', DAILY_REVENUE.replace(
        "        .group_by('day')",
        "        .filter(pl.col('day') == dt.date.fromisoformat(kwargs['day']))\n"
        "        .group_by('day')",
    ).replace('    import polars as pl\n',
              '    import datetime as dt\n\n    import polars as pl\n'))


def _variable_grade(root: Path) -> None:
    run = mage(root, 'run', PROJECT, 'daily_revenue', '--var', 'day=2025-01-31')
    assert run.returncode == 0, f'the run failed: {run.stdout[-2000:]}{run.stderr[-2000:]}'
    shown = output(root, 'daily_revenue', 'daily_revenue')
    assert shown.get('rows') == 1, f"expected one row for the day, got {shown.get('rows')}"
    assert str(shown['head'][0]['day']).startswith('2025-01-31'), shown['head']


VARIABLE = Task(
    id='variable_one_day',
    skills=['mageml-variables'],
    prompt=(
        'In the MageML project shop, the pipeline daily_revenue computes every day. Make it '
        'take a run variable day (an ISO date such as 2025-01-31) and compute only that day, '
        'so that mage run shop daily_revenue --var day=2025-01-31 gives one row.'
    ),
    setup=_variable_setup,
    reference=_variable_reference,
    grade=_variable_grade,
)


# ---- a DuckDB SQL block --------------------------------------------------------------------

def _sql_setup(root: Path) -> None:
    base(root)
    write(root, 'data_loaders/load_orders.py', LOAD_ORDERS)
    pipeline(root, 'status_counts', [('load_orders', 'data_loader', 'python', [])])


def _sql_reference(root: Path) -> None:
    write(root, 'transformers/count_by_status.sql', '''
        SELECT status, count(DISTINCT order_id) AS orders
        FROM {{ df_1 }}
        GROUP BY status
        ORDER BY status
    ''')
    meta = root / PROJECT / 'pipelines' / 'status_counts' / 'metadata.yaml'
    meta.write_text(textwrap.dedent('''
        blocks:
        - uuid: load_orders
          type: data_loader
          language: python
          upstream_blocks: []
          downstream_blocks: [count_by_status]
        - uuid: count_by_status
          type: transformer
          language: sql
          configuration:
            data_provider: duckdb
            data_provider_profile: default
            export_write_policy: replace
          upstream_blocks: [load_orders]
          downstream_blocks: []
        name: status_counts
        type: python
        uuid: status_counts
    ''').lstrip())


def _sql_grade(root: Path) -> None:
    run = mage(root, 'run', PROJECT, 'status_counts')
    assert run.returncode == 0, f'the run failed: {run.stdout[-2000:]}{run.stderr[-2000:]}'
    import yaml

    meta = yaml.safe_load(
        (root / PROJECT / 'pipelines' / 'status_counts' / 'metadata.yaml').read_text()) or {}
    # Any YAML style the agent wrote: the block, not the file's layout, is graded.
    sql = [b.get('uuid') for b in meta.get('blocks') or []
           if isinstance(b, dict) and b.get('language') == 'sql']
    assert sql, 'no SQL block in the pipeline'
    block = sql[0]
    counts = {r['status']: r['orders'] for r in output(root, 'status_counts', block)['head']}
    expected = {'cancelled': 1474, 'completed': 27614, 'returned': 912}
    assert counts == expected, f'counts {counts}, expected {expected}'


SQL = Task(
    id='sql_block_duckdb',
    skills=['mageml-sql-blocks', 'mageml-duckdb'],
    prompt=(
        'In the MageML project shop, add to the pipeline status_counts a SQL block run on '
        'DuckDB, after load_orders, that counts distinct orders per status (columns status '
        'and orders). Run the pipeline.'
    ),
    setup=_sql_setup,
    reference=_sql_reference,
    grade=_sql_grade,
)


# ---- a data contract -----------------------------------------------------------------------

def _contract_reference(root: Path) -> None:
    write(root, 'contracts/daily_revenue.yaml', '''
        version: 1.0.0
        owner: analytics
        description: One row per day, revenue in USD.
        columns:
          day: {type: date, nullable: false}
          orders: {type: integer, min: 0}
          revenue_usd: {type: float, min: 0}
        unique: [day]
        min_rows: 1
    ''')
    meta = root / PROJECT / 'pipelines' / 'daily_revenue' / 'metadata.yaml'
    meta.write_text(meta.read_text().replace(
        '- uuid: daily_revenue\n',
        '- uuid: daily_revenue\n  configuration:\n    contract:\n      name: daily_revenue\n'
        '      enforcement: fail\n',
    ))


def _contract_grade(root: Path) -> None:
    contract = root / PROJECT / 'contracts' / 'daily_revenue.yaml'
    assert contract.exists(), 'no contracts/daily_revenue.yaml'
    import yaml

    rules = yaml.safe_load(contract.read_text()) or {}
    assert 'day' in (rules.get('unique') or []), f"unique: {rules.get('unique')}"
    meta = yaml.safe_load(
        (root / PROJECT / 'pipelines' / 'daily_revenue' / 'metadata.yaml').read_text()) or {}
    attached = [b for b in meta.get('blocks') or [] if isinstance(b, dict)
                and ((b.get('configuration') or {}).get('contract'))]
    assert attached, 'the contract is not attached to a block'
    run = mage(root, 'run', PROJECT, 'daily_revenue')
    assert run.returncode == 0, f'the run failed: {run.stdout[-2000:]}{run.stderr[-2000:]}'
    checked = mage(root, 'contract-check', PROJECT, 'daily_revenue', 'daily_revenue')
    assert checked.returncode == 0, f'contract-check: {checked.stdout}{checked.stderr}'


CONTRACT = Task(
    id='contract_daily_revenue',
    skills=['mageml-data-quality'],
    prompt=(
        'In the MageML project shop, the block daily_revenue of the pipeline daily_revenue '
        'outputs day, orders and revenue_usd. Add a data contract named daily_revenue that '
        'requires one row per day, no missing day, and no negative orders or revenue, and '
        'make the run fail when it is broken. Show that the pipeline still runs.'
    ),
    setup=_variable_setup,
    reference=_contract_reference,
    grade=_contract_grade,
)


# ---- an export that is safe to rerun -----------------------------------------------------

def _export_reference(root: Path) -> None:
    write(root, 'data_exporters/export_daily_revenue.py', '''
        from os import path

        from mage_ai.io.config import ConfigFileLoader
        from mage_ai.io.duckdb import DuckDB
        from mage_ai.settings.repo import get_repo_path


        @data_exporter
        def export_daily_revenue(daily, *args, **kwargs):
            config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'), 'warehouse')
            DuckDB.with_config(config).export(
                daily.to_pandas(), 'main', 'daily_revenue', if_exists='replace',
            )
    ''')
    io = root / PROJECT / 'io_config.yaml'
    io.write_text(io.read_text() + '\nwarehouse:\n  DUCKDB_DATABASE: data/warehouse.duckdb\n'
                  '  DUCKDB_SCHEMA: main\n')
    pipeline(root, 'daily_revenue', [
        ('load_orders', 'data_loader', 'python', []),
        ('daily_revenue', 'transformer', 'python', ['load_orders']),
        ('export_daily_revenue', 'data_exporter', 'python', ['daily_revenue']),
    ])


def _export_grade(root: Path) -> None:
    for attempt in (1, 2):
        run = mage(root, 'run', PROJECT, 'daily_revenue')
        assert run.returncode == 0, \
            f'run {attempt} failed: {run.stdout[-2000:]}{run.stderr[-2000:]}'
    database = root / PROJECT / 'data' / 'warehouse.duckdb'
    assert database.exists(), 'no data/warehouse.duckdb'
    import duckdb

    # Column names may change on export (day is a reserved word there): count rows.
    with duckdb.connect(str(database), read_only=True) as connection:
        rows, distinct = connection.execute(
            'SELECT count(*), (SELECT count(*) FROM (SELECT DISTINCT * FROM main.daily_revenue))'
            ' FROM main.daily_revenue').fetchone()
    assert rows == distinct == 365, f'{rows} rows ({distinct} distinct) after two runs'


EXPORT = Task(
    id='export_rerun_safe',
    skills=['mageml-export-data', 'mageml-duckdb'],
    prompt=(
        'In the MageML project shop, add an exporter to the pipeline daily_revenue that writes '
        'the daily_revenue output to the table main.daily_revenue in the DuckDB file '
        'shop/data/warehouse.duckdb. Running the pipeline twice must leave one row per day, '
        'not two. Run it twice to show it.'
    ),
    setup=_variable_setup,
    reference=_export_reference,
    grade=_export_grade,
)


# ---- a schedule kept in the project's files ------------------------------------------------

def _trigger_reference(root: Path) -> None:
    write(root, 'pipelines/daily_revenue/triggers.yaml', '''
        triggers:
        - name: daily_0600
          schedule_type: time
          schedule_interval: "0 6 * * *"
          start_time: 2026-01-01
          status: active
    ''')


def _trigger_grade(root: Path) -> None:
    import yaml

    path = root / PROJECT / 'pipelines' / 'daily_revenue' / 'triggers.yaml'
    assert path.exists(), 'no triggers.yaml in the pipeline (the schedule is not in files)'
    triggers = (yaml.safe_load(path.read_text()) or {}).get('triggers') or []
    found = [t for t in triggers if str(t.get('schedule_type', 'time')) == 'time'
             and str(t.get('schedule_interval')) in ('0 6 * * *', '0 6 * * * ')
             and str(t.get('status')) == 'active']
    assert found, f'no active trigger at 06:00 UTC daily: {triggers}'


TRIGGER = Task(
    id='trigger_in_files',
    skills=['mageml-triggers'],
    prompt=(
        'In the MageML project shop, schedule the pipeline daily_revenue to run every day at '
        '06:00 UTC. Keep the schedule in the project\'s files so it is reviewed in Git, and '
        'turn it on.'
    ),
    setup=_variable_setup,
    reference=_trigger_reference,
    grade=_trigger_grade,
)


TASKS = [BUILD, DEBUG, TEST, VARIABLE, SQL, CONTRACT, EXPORT, TRIGGER]
