"""
`mage agents` through the Rust front end, as users run it: install puts the skills and a
section of AGENTS.md in a project, keeps the user's text and edits, and check says whether
they are this MageML's. The skills' worked examples run as the skills write them.
"""
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from mage_ai.cli import launch

ROOT = Path(__file__).resolve().parents[3]
SKILLS = ROOT / '.agents' / 'skills'


def binary():
    configured = os.getenv('MAGE_CLI_BINARY')
    if configured:
        return configured
    candidate = Path(sys.executable).parent / launch.RUST_CLI
    return str(candidate) if candidate.is_file() else None


class AgentsCliTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.binary = binary()
        if cls.binary is None:
            if os.getenv('CI'):
                raise AssertionError('mage-cli is not installed (rust/mageml_cli)')
            raise unittest.SkipTest('mage-cli is not built (uv sync builds it)')

    def setUp(self):
        self.work = Path(tempfile.mkdtemp(prefix='mage_agents_'))
        (self.work / '.git').mkdir()
        (self.work / 'shop').mkdir()
        (self.work / 'shop' / 'metadata.yaml').write_text('project_type: standalone\n')

    def mage(self, *args):
        env = dict(os.environ, MAGE_CLI_PYTHON=sys.executable,
                   MAGE_AGENT_SKILLS=str(ROOT / 'mage_ai' / 'agent_skills'),
                   MAGE_AGENT_SKILLS_VERSION='9.9.9', NO_COLOR='1')
        return subprocess.run([self.binary, *args], capture_output=True, text=True, env=env,
                              cwd=self.work, timeout=60)

    def test_install_writes_the_skills_and_a_section_of_agents_md(self):
        (self.work / 'AGENTS.md').write_text('# Team rules\n\nTabs.\n')
        done = self.mage('agents', 'install', 'shop')
        self.assertEqual(done.returncode, 0, done.stderr)
        shipped = user_skills()
        installed = sorted(p.name for p in (self.work / '.agents' / 'skills').iterdir())
        self.assertEqual(installed, shipped)
        text = (self.work / 'AGENTS.md').read_text()
        self.assertTrue(text.startswith('# Team rules\n\nTabs.\n'))
        self.assertIn('MageML project in `shop`', text)
        self.assertIn('`.agents/skills/<skill>/SKILL.md`', text)
        # Where to start, then every skill under its area, in working order.
        self.assertIn('### Start here', text)
        self.assertLess(text.index('#### Design and build pipelines'),
                        text.index('| `mageml-build-pipeline` | Creates'))
        self.assertNotIn('#### Other', text, 'a skill is in no area of areas.yaml')
        for name in shipped:
            self.assertIn(f'`{name}`', text)
        self.assertNotRegex(text, r'\{\{\w+\}\}')

        check = self.mage('agents', 'check', 'shop')
        self.assertEqual(check.returncode, 0, check.stdout + check.stderr)

        # Installing again changes nothing.
        again = self.mage('agents', 'install', 'shop')
        self.assertIn('unchanged', again.stdout)
        self.assertEqual((self.work / 'AGENTS.md').read_text(), text)

    def test_an_edited_skill_stays_until_force(self):
        self.mage('agents', 'install', 'shop')
        skill = next((self.work / '.agents' / 'skills').iterdir()) / 'SKILL.md'
        skill.write_text(skill.read_text() + '\nOur own note.\n')

        check = self.mage('agents', 'check', 'shop')
        self.assertEqual(check.returncode, 1)
        self.assertRegex(check.stdout, rf'edited\s+{re.escape(skill.parent.name)}')

        kept = self.mage('agents', 'install', 'shop')
        self.assertIn('kept as you edited them', kept.stdout)
        self.assertIn('Our own note.', skill.read_text())

        forced = self.mage('agents', 'install', 'shop', '--force')
        self.assertEqual(forced.returncode, 0, forced.stderr)
        self.assertNotIn('Our own note.', skill.read_text())
        self.assertEqual(self.mage('agents', 'check', 'shop').returncode, 0)

    def test_check_says_when_nothing_is_installed(self):
        done = self.mage('agents', 'check', 'shop')
        self.assertEqual(done.returncode, 1)
        self.assertIn('mage agents install', done.stderr)

    def test_list_names_every_skill(self):
        done = self.mage('agents', 'list', '--json')
        self.assertEqual(done.returncode, 0, done.stderr)
        import json

        skills = json.loads(done.stdout)['skills']
        names = [s['name'] for s in skills]
        self.assertEqual(sorted(names), user_skills())
        # Listed by area, the first skill to open first.
        self.assertEqual(names[0], 'mageml-concepts')
        self.assertEqual(skills[0]['area'], 'Understand MageML and set it up')
        self.assertTrue(all(s['area'] for s in skills), 'a skill is in no area')

    def test_a_moved_skills_folder_leaves_no_copy_behind(self):
        # An install to another folder left the first copy, and check said all was current
        # while that copy held an edited file (external review, 2026-12-16).
        self.mage('agents', 'install', 'shop')
        first = self.work / '.agents' / 'skills'
        edited = first / user_skills()[0] / 'SKILL.md'
        edited.write_text(edited.read_text() + '\nOur own note.\n')
        moved = self.mage('agents', 'install', 'shop', '--skills-dir', '.tool/skills')
        self.assertEqual(moved.returncode, 0, moved.stderr)
        self.assertIn('.agents/skills is no longer installed', moved.stdout)
        left = sorted(p.name for p in first.iterdir())
        self.assertEqual(left, [edited.parent.name],
                         f'only the edited skill should stay in {first}, found {left}')
        self.assertIn('Our own note.', edited.read_text())
        check = self.mage('agents', 'check', 'shop')
        self.assertEqual(check.returncode, 1, 'a stray edited copy must fail the check')
        self.assertIn('stray', check.stdout)
        self.assertIn('.agents/skills (1 skill)', check.stdout)

    def test_several_folders_and_instructions_files(self):
        (self.work / 'CLAUDE.md').write_text('# Our notes\n')
        both = ('--skills-dir', '.agents/skills', '--skills-dir', '.claude/skills',
                '--instructions-file', 'AGENTS.md', '--instructions-file', 'CLAUDE.md')
        done = self.mage('agents', 'install', 'shop', *both)
        self.assertEqual(done.returncode, 0, done.stderr)
        for folder in ('.agents/skills', '.claude/skills'):
            installed = sorted(p.name for p in (self.work / folder).iterdir())
            self.assertEqual(installed, user_skills(), f'{folder} should hold every skill')
        for file in ('AGENTS.md', 'CLAUDE.md'):
            self.assertIn('mageml-agents:start', (self.work / file).read_text(),
                          f'{file} should have the section')
        check = self.mage('agents', 'check', 'shop', '--json')
        self.assertEqual(check.returncode, 0, check.stdout)
        import json

        report = json.loads(check.stdout)
        self.assertEqual(sorted(report['folders']), ['.agents/skills', '.claude/skills'])
        self.assertEqual(report['instructions'],
                         {'AGENTS.md': 'current', 'CLAUDE.md': 'current'})

        # Back to the defaults: the second folder and the second file's section go.
        self.mage('agents', 'install', 'shop')
        self.assertFalse((self.work / '.claude' / 'skills').exists(),
                         '.claude/skills should be removed with nothing edited in it')
        self.assertEqual((self.work / 'CLAUDE.md').read_text(), '# Our notes\n',
                         'CLAUDE.md should keep only the text that was there before')
        self.assertEqual(self.mage('agents', 'check', 'shop').returncode, 0)

    def test_pack_zips_each_skill(self):
        import zipfile

        done = self.mage('agents', 'pack', '--out', 'zips')
        self.assertEqual(done.returncode, 0, done.stderr)
        zips = sorted(p.stem for p in (self.work / 'zips').glob('*.zip'))
        self.assertEqual(zips, user_skills())
        name = user_skills()[0]
        with zipfile.ZipFile(self.work / 'zips' / f'{name}.zip') as archive:
            self.assertIsNone(archive.testzip(), 'every entry should pass its CRC check')
            self.assertIn(f'{name}/SKILL.md', archive.namelist())
            shipped = (SKILLS / name / 'SKILL.md').read_bytes()
            self.assertEqual(archive.read(f'{name}/SKILL.md'), shipped)


def user_skills():
    """The skills `mage agents` installs: all but the maintainers' (mageml-dev-*)."""
    return sorted(p.name for p in SKILLS.iterdir()
                  if (p / 'SKILL.md').is_file() and not p.name.startswith('mageml-dev-'))


def code_blocks(text: str, language: str):
    """The code blocks of a language, without the indent of the list item they sit in."""
    import textwrap

    return [textwrap.dedent(body) for _, body in
            re.findall(rf'^( *)```{language}\n(.*?)^\1```', text, re.S | re.M)]


@unittest.skipUnless(os.getenv('MAGE_TEST_CLI_EXAMPLES') or os.getenv('CI'),
                     'runs pipelines; set MAGE_TEST_CLI_EXAMPLES=1')
class BuildPipelineExampleTest(unittest.TestCase):
    """mageml-build-pipeline's complete pipeline, every file as the skill prints it, on the
    retail sample data: it validates, runs, gives the rows the skill shows, and a second run
    leaves the same file."""

    def test_the_complete_pipeline_runs_as_written(self):
        cli = binary()
        if cli is None:
            self.skipTest('mage-cli is not built')
        text = (SKILLS / 'mageml-build-pipeline' / 'SKILL.md').read_text()
        # Each file of the example starts with a comment naming its path.
        files = {}
        for language in ('yaml', 'python'):
            for body in code_blocks(text, language):
                first, _, rest = body.partition('\n')
                if first.startswith('# ') and '/' in first:
                    files[first[2:].strip()] = rest
        self.assertEqual(sorted(files), [
            'data_exporters/save_revenue_by_day.py', 'data_loaders/load_orders.py',
            'pipelines/daily_revenue/metadata.yaml', 'transformers/revenue_by_day.py',
        ])
        work = Path(tempfile.mkdtemp(prefix='skill_build_'))
        env = dict(os.environ, MAGE_CLI_PYTHON=sys.executable,
                   MAGE_DATA_DIR=str(work / 'data'),
                   MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{work}/mage.db',
                   DISABLE_AUTO_BROWSER_OPEN='1')
        env.pop('ENV', None)

        def mage(*args):
            return subprocess.run([cli, *args], capture_output=True, text=True, env=env,
                                  cwd=work, timeout=600)

        self.assertEqual(mage('init', 'shop').returncode, 0)
        self.assertEqual(mage('examples', 'retail', 'shop').returncode, 0)
        for path, body in files.items():
            target = work / 'shop' / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(body)

        valid = mage('pipelines', 'validate', 'shop', 'daily_revenue')
        self.assertEqual(valid.returncode, 0, valid.stdout + valid.stderr)
        self.assertIn('daily_revenue is valid: 3 blocks', valid.stdout)
        for attempt in (1, 2):
            run = mage('run', 'shop', 'daily_revenue')
            self.assertEqual(run.returncode, 0,
                             f'run {attempt}: ' + run.stdout[-3000:] + run.stderr[-3000:])
            self.assertIn('4 tests in 3 blocks, all passed.', run.stdout)
        shown = mage('outputs', 'show', 'shop', 'daily_revenue', 'revenue_by_day', '--rows', '3')
        self.assertEqual(shown.returncode, 0, shown.stdout + shown.stderr)
        # The numbers the skill prints.
        self.assertIn('365 rows, 3 columns', shown.stdout)
        self.assertRegex(shown.stdout, r'2024-07-01\s+82\s+5770\.18')
        self.assertIn('365 rows, 3 columns', text)
        self.assertIn('2024-07-01      82      5770.18', text)

        import pyarrow.parquet as pq

        saved = pq.read_table(work / 'shop' / 'output' / 'revenue_by_day.parquet')
        self.assertEqual(saved.num_rows, 365, 'two runs must leave one row per day')


@unittest.skipUnless(os.getenv('MAGE_TEST_CLI_EXAMPLES') or os.getenv('CI'),
                     'runs pipelines; set MAGE_TEST_CLI_EXAMPLES=1')
class SqlBlocksExampleTest(unittest.TestCase):
    """mageml-sql-blocks' configuration and query, as written, on DuckDB, run twice."""

    def test_the_example_runs_and_replace_keeps_one_run_s_rows(self):
        import yaml

        cli = binary()
        if cli is None:
            self.skipTest('mage-cli is not built')
        text = (SKILLS / 'mageml-sql-blocks' / 'SKILL.md').read_text()
        block = yaml.safe_load(code_blocks(text, 'yaml')[0])[0]
        block['configuration'].update(data_provider='duckdb', data_provider_profile='duck')
        query = code_blocks(text, 'sql')[0]
        work = Path(tempfile.mkdtemp(prefix='skill_sql_'))
        env = dict(os.environ, MAGE_CLI_PYTHON=sys.executable,
                   MAGE_DATA_DIR=str(work / 'data'),
                   MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{work}/mage.db',
                   DISABLE_AUTO_BROWSER_OPEN='1')
        env.pop('ENV', None)

        def mage(*args):
            return subprocess.run([cli, *args], capture_output=True, text=True, env=env,
                                  cwd=work, timeout=600)

        self.assertEqual(mage('init', 'shop').returncode, 0)
        project = work / 'shop'
        with open(project / 'io_config.yaml', 'a') as config:
            config.write('\nduck:\n  DUCKDB_DATABASE: shop.duckdb\n  DUCKDB_SCHEMA: main\n')
        pipeline = dict(uuid='daily', type='python', blocks=[
            dict(uuid='load_orders', type='data_loader', language='python'),
            block,
            dict(uuid='check_revenue', type='data_exporter', language='python',
                 upstream_blocks=[block['uuid']]),
        ])
        (project / 'pipelines' / 'daily').mkdir()
        (project / 'pipelines' / 'daily' / 'metadata.yaml').write_text(yaml.safe_dump(pipeline))
        (project / 'data_loaders' / 'load_orders.py').write_text(
            "import pandas as pd\n\n"
            "if 'data_loader' not in globals():\n"
            "    from mage_ai.data_preparation.decorators import data_loader\n\n\n"
            "@data_loader\n"
            "def load(*args, **kwargs):\n"
            "    return pd.DataFrame({'day': ['2026-01-01', '2026-01-02', '2026-01-02'],\n"
            "                         'amount': [1.0, 2.0, 3.0]})\n")
        (project / 'transformers' / f"{block['uuid']}.sql").write_text(query)
        (project / 'data_exporters' / 'check_revenue.py').write_text(
            "if 'data_exporter' not in globals():\n"
            "    from mage_ai.data_preparation.decorators import data_exporter\n\n\n"
            "@data_exporter\n"
            "def check(revenue, *args, **kwargs):\n"
            "    rows = revenue.to_dict('records')\n"
            "    assert len(rows) == 1, f'expected one day, got {rows}'\n"
            "    assert rows[0]['revenue'] == 5.0 and rows[0]['orders'] == 2, rows\n")
        for _ in range(2):
            run = mage('run', 'shop', 'daily', '--var', 'start_day=2026-01-02')
            self.assertEqual(run.returncode, 0, run.stdout[-3000:] + run.stderr[-3000:])


@unittest.skipUnless(os.getenv('MAGE_TEST_CLI_EXAMPLES') or os.getenv('CI'),
                     'runs pipelines; set MAGE_TEST_CLI_EXAMPLES=1')
class DuckdbExampleTest(unittest.TestCase):
    """mageml-duckdb's profile, SQL blocks (one over Parquet files, one raw COPY) and Python
    loader, as written, run from outside the project."""

    def test_the_examples_run(self):
        import yaml

        cli = binary()
        if cli is None:
            self.skipTest('mage-cli is not built')
        text = (SKILLS / 'mageml-duckdb' / 'SKILL.md').read_text()
        profile = yaml.safe_load(code_blocks(text, 'yaml')[0])['default']
        block = yaml.safe_load(code_blocks(text, 'yaml')[1])[0]
        query, copy = code_blocks(text, 'sql')[:2]
        loader = code_blocks(text, 'python')[0]
        work = Path(tempfile.mkdtemp(prefix='skill_duckdb_'))
        env = dict(os.environ, MAGE_CLI_PYTHON=sys.executable,
                   MAGE_DATA_DIR=str(work / 'data'),
                   MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{work}/mage.db',
                   DISABLE_AUTO_BROWSER_OPEN='1')
        env.pop('ENV', None)

        def mage(*args):
            # From the work folder, not the project: relative paths are the project's.
            return subprocess.run([cli, *args], capture_output=True, text=True, env=env,
                                  cwd=work, timeout=600)

        def output(run):
            return run.stdout[-3000:] + run.stderr[-3000:]

        self.assertEqual(mage('init', 'shop').returncode, 0)
        project = work / 'shop'
        # As text: the file's templates ({{ env_var(...) }}) don't survive a YAML round trip.
        settings = (project / 'io_config.yaml').read_text()
        self.assertIn('DUCKDB_DATABASE: database\n', settings)
        (project / 'io_config.yaml').write_text(settings.replace(
            'DUCKDB_DATABASE: database\n',
            f"DUCKDB_DATABASE: {profile['DUCKDB_DATABASE']}\n", 1))
        (project / 'data' / 'orders').mkdir(parents=True)
        (project / 'data_loaders' / 'load_orders.py').write_text(
            "import datetime as dt\n\nimport polars as pl\n\n"
            "if 'data_loader' not in globals():\n"
            "    from mage_ai.data_preparation.decorators import data_loader\n\n\n"
            "@data_loader\n"
            "def load(*args, **kwargs):\n"
            "    for day, amounts in (('2026-12-01', [5, 20]), ('2026-12-02', [30])):\n"
            "        pl.DataFrame({'order_id': range(len(amounts)),\n"
            "                      'day': [dt.date.fromisoformat(day)] * len(amounts),\n"
            "                      'amount': amounts}).write_parquet(\n"
            "            f'data/orders/{day}.parquet')\n"
            "    frame = pl.read_parquet('data/orders/*.parquet')\n"
            "    frame.write_parquet('data/orders.parquet')\n"
            "    return frame\n")
        (project / 'transformers' / f"{block['uuid']}.sql").write_text(query)
        (project / 'data_exporters' / 'by_day.sql').write_text(copy)
        (project / 'data_exporters' / 'save_orders.py').write_text(
            "from os import path\n\n"
            "from mage_ai.data_preparation.repo_manager import get_repo_path\n"
            "from mage_ai.io.config import ConfigFileLoader\n"
            "from mage_ai.io.duckdb import DuckDB\n\n"
            "if 'data_exporter' not in globals():\n"
            "    from mage_ai.data_preparation.decorators import data_exporter\n\n\n"
            "@data_exporter\n"
            "def save(orders, *args, **kwargs):\n"
            "    config = ConfigFileLoader(path.join(get_repo_path(), 'io_config.yaml'),"
            " 'default')\n"
            "    with DuckDB.with_config(config) as duck:\n"
            "        duck.export(orders, schema_name='main', table_name='orders',\n"
            "                    allow_reserved_words=True)\n")
        (project / 'data_exporters' / 'check_revenue.py').write_text(
            "if 'data_exporter' not in globals():\n"
            "    from mage_ai.data_preparation.decorators import data_exporter\n\n\n"
            "@data_exporter\n"
            "def check(revenue, *args, **kwargs):\n"
            "    rows = sorted((str(r['day']), r['revenue'], r['orders'])\n"
            "                  for r in revenue.to_dict('records'))\n"
            "    expected = [('2026-12-01', 25, 2), ('2026-12-02', 30, 1)]\n"
            "    assert rows == expected, f'expected {expected}, got {rows}'\n")
        (project / 'data_loaders' / 'big_orders.py').write_text(loader)
        raw = dict(uuid='by_day', type='data_exporter', language='sql',
                   upstream_blocks=['load_orders'],
                   configuration=dict(data_provider='duckdb', data_provider_profile='default',
                                      use_raw_sql=True))
        pipelines = dict(
            daily=[dict(uuid='load_orders', type='data_loader', language='python'), block,
                   dict(uuid='check_revenue', type='data_exporter', language='python',
                        upstream_blocks=[block['uuid']]),
                   raw,
                   dict(uuid='save_orders', type='data_exporter', language='python',
                        upstream_blocks=['load_orders'])],
            big=[dict(uuid='big_orders', type='data_loader', language='python')],
        )
        for name, blocks in pipelines.items():
            (project / 'pipelines' / name).mkdir()
            (project / 'pipelines' / name / 'metadata.yaml').write_text(
                yaml.safe_dump(dict(uuid=name, type='python', blocks=blocks)))
        for name in ('daily', 'big'):
            run = mage('run', 'shop', name, '--max-parallel', '1')
            self.assertEqual(run.returncode, 0, f'pipeline {name} failed:\n{output(run)}')
        folders = sorted(p.name for p in (project / 'data' / 'orders_by_day').iterdir())
        self.assertEqual(folders, ['day=2026-12-01', 'day=2026-12-02'],
                         f'the raw COPY block should write one folder per day, got {folders}')
        self.assertTrue((project / 'data' / 'lake.duckdb').is_file(),
                        'the profile should put the database at data/lake.duckdb')


@unittest.skipUnless(os.getenv('MAGE_TEST_CLI_EXAMPLES') or os.getenv('CI'),
                     'runs pipelines; set MAGE_TEST_CLI_EXAMPLES=1')
class AmplitudeExampleTest(unittest.TestCase):
    """mageml-amplitude's loader, transformer and exporter (references/python-client.md), as
    written, against the local Amplitude: events in, one row per user, properties sent."""

    def test_the_python_blocks_run(self):
        import datetime as dt

        import yaml

        from mage_ai.examples import amplitude

        cli = binary()
        if cli is None:
            self.skipTest('mage-cli is not built')
        text = (SKILLS / 'mageml-amplitude' / 'references' / 'python-client.md').read_text()
        load, transform, send = code_blocks(text, 'python')[:3]
        work = Path(tempfile.mkdtemp(prefix='skill_amplitude_'))
        events = amplitude.demo_events(days=8, now=dt.datetime.now(dt.timezone.utc))
        with amplitude.FakeAmplitude(events) as fake:
            env = dict(os.environ, MAGE_CLI_PYTHON=sys.executable,
                       MAGE_DATA_DIR=str(work / 'data'),
                       MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{work}/mage.db',
                       DISABLE_AUTO_BROWSER_OPEN='1',
                       AMPLITUDE_API_KEY=amplitude.API_KEY,
                       AMPLITUDE_SECRET_KEY=amplitude.SECRET_KEY)
            env.pop('ENV', None)

            def mage(*args):
                return subprocess.run([cli, *args], capture_output=True, text=True, env=env,
                                      cwd=work, timeout=600)

            self.assertEqual(mage('init', 'music').returncode, 0)
            project = work / 'music'
            settings = (project / 'io_config.yaml').read_text()
            self.assertIn('  AMPLITUDE_REGION: US\n', settings)
            (project / 'io_config.yaml').write_text(settings.replace(
                '  AMPLITUDE_REGION: US\n',
                f'  AMPLITUDE_REGION: US\n  AMPLITUDE_HOST: {fake.url}\n', 1))
            for folder, name, code in (('data_loaders', 'load_events', load),
                                       ('transformers', 'user_features', transform),
                                       ('data_exporters', 'send_features', send)):
                (project / folder / f'{name}.py').write_text(code)
            blocks = [
                dict(uuid='load_events', type='data_loader', language='python'),
                dict(uuid='user_features', type='transformer', language='python',
                     upstream_blocks=['load_events']),
                dict(uuid='send_features', type='data_exporter', language='python',
                     upstream_blocks=['user_features']),
            ]
            (project / 'pipelines' / 'listeners').mkdir()
            (project / 'pipelines' / 'listeners' / 'metadata.yaml').write_text(
                yaml.safe_dump(dict(uuid='listeners', type='python', blocks=blocks)))
            run = mage('run', 'music', 'listeners')
            self.assertEqual(run.returncode, 0, run.stdout[-3000:] + run.stderr[-3000:])
            users = {e.get('user_id') for e in events if e.get('user_id')}
            self.assertTrue(fake.users, 'the exporter sent no user properties')
            self.assertLessEqual(set(fake.users), users,
                                 'properties went to users the events do not have')
            sample = next(iter(fake.users.values()))
            self.assertIn('skip_rate', sample, f'expected the features as properties: {sample}')
