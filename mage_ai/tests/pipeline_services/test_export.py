"""
mage export service: what it captures from a project, what it refuses, and an exported
pipeline run by mage-service with the same outputs as the pipeline run by Mage.
"""
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import textwrap
import unittest
import unittest.mock
import warnings
from pathlib import Path

import polars as pl
import yaml

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.repo_manager import init_project_uuid
from mage_ai.pipeline_services import export
from mage_ai.settings.repo import set_repo_path
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.shared.tracking_utils import use_temporary_mlflow

REPO = Path(__file__).resolve().parents[3]


def _service_binary(target: str = 'debug') -> Path:
    """
    MAGE_SERVICE_BINARY, or cargo's debug build in the repository (target/<target>). A debug
    build older than the engine's sources would fail tests on features it lacks: it counts as
    missing, so those tests skip until it is rebuilt.
    """
    configured = os.environ.get('MAGE_SERVICE_BINARY')
    if configured:
        return Path(configured)
    service = REPO / 'mage_ai' / 'pipeline_services' / 'service'
    built = service / 'target' / target / 'mage-service'
    if built.is_file():
        newest = max((p.stat().st_mtime for p in (service / 'crates').rglob('*.rs')), default=0)
        if newest > built.stat().st_mtime:
            warnings.warn(f'{built} is older than the engine sources: the tests that run it '
                          'skip. Rebuild it, or set MAGE_SERVICE_BINARY.', stacklevel=2)
            return built.with_name('mage-service (older than its sources)')
    return built


SERVICE_BINARY = _service_binary()
# The engine with every stream connector (integration_tests/exported_services.py builds it in
# target/streams). Stream tests used the default build, which the other tests rebuild
# without Kafka: they failed on "built without Kafka" (I-1034).
STREAM_SERVICE_BINARY = _service_binary('streams/debug')
WORKER = REPO / 'mage_ai' / 'pipeline_services' / 'runtime' / 'worker.py'

LOAD = '''
    import pandas as pd

    from {project}.utils.rates import RATE

    if 'data_loader' not in globals():
        from mage_ai.data_preparation.decorators import data_loader


    @data_loader
    def load(*args, **kwargs):
        rows = int(kwargs.get('rows', 6))
        return pd.DataFrame({{
            'id': pd.Series(range(rows), dtype='Int64'),
            'amount': [i * RATE for i in range(rows)],
            'region': pd.Categorical(['north', 'south', 'east'] * (rows // 3)),
        }})
'''
SUMMARIZE = '''
    import polars as pl


    @transformer
    def summarize(frame, **kwargs):
        return (
            pl.from_pandas(frame)
            .group_by('region')
            .agg(total=pl.col('amount').sum(), rows=pl.len())
            .sort('region')
        )


    @test
    def has_every_region(output, *args):
        assert output.height == 3, output
'''
EXPORT = '''
    @data_exporter
    def export(summary, *args, **kwargs):
        return {'regions': summary.height}
'''


class ExportTestCase(DBTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        # The blocks import `<project>.utils`. The test project is named test, like the
        # package of Python's own tests, which interpreters from pyenv and python.org ship
        # and Python finds before the project.
        cls.repo_path = os.path.join(cls._test_directory, 'shop')
        os.mkdir(cls.repo_path)
        set_repo_path(cls.repo_path)
        init_project_uuid()

    def setUp(self):
        super().setUp()
        self.project = Path(self.repo_path).resolve()
        (self.project / 'utils').mkdir(exist_ok=True)
        (self.project / 'utils' / '__init__.py').write_text('')
        (self.project / 'utils' / 'rates.py').write_text('RATE = 1.5\n')
        self.pipeline = Pipeline.create(self._testMethodName, repo_path=self.repo_path)
        self.addCleanup(self.pipeline.delete)

    def add(self, name, kind, code, upstream=(), language='python', **kwargs):
        block = Block.create(
            f'{self.pipeline.uuid}_{name}', kind, self.repo_path, language=language, **kwargs,
        )
        Path(block.file_path).write_text(textwrap.dedent(code))
        self.pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    def chain(self):
        load = self.add('load', 'data_loader', LOAD.format(project=self.project.name))
        summary = self.add('summary', 'transformer', SUMMARIZE, upstream=[load])
        exported = self.add('export', 'data_exporter', EXPORT, upstream=[summary])
        return load, summary, exported


class CaptureTest(ExportTestCase):
    def test_a_pipeline_is_captured_with_its_shared_code_and_packages(self):
        load, summary, exported = self.chain()

        captured = export.capture(self.repo_path, [self.pipeline.uuid], name='Sales Service')

        self.assertEqual(captured.name, 'sales-service')
        pipeline = captured.manifest['pipelines'][0]
        self.assertEqual(
            [(b['uuid'], b['upstream']) for b in pipeline['blocks']],
            [(load.uuid, []), (summary.uuid, [load.uuid]), (exported.uuid, [summary.uuid])],
        )
        self.assertEqual(pipeline['blocks'][0]['retry']['retries'], 0)
        files = {str(p.relative_to(self.project)) for p in captured.files}
        # The loader imports utils.rates; the package's __init__ comes along.
        self.assertTrue({'utils/rates.py', 'utils/__init__.py'} <= files, files)
        self.assertIn('pandas', captured.requirements)
        self.assertIn('polars', captured.requirements)
        self.assertIn('pyarrow', captured.requirements)
        self.assertNotIn('mage-ml', captured.requirements)
        # Namespace packages and Mage's optional imports stay out.
        self.assertFalse(any(name.startswith('google-') for name in captured.requirements))
        self.assertNotIn('scipy', captured.requirements)

    def test_never_retry_is_in_the_manifest_only_when_it_is_set(self):
        load, summary, _ = self.chain()
        load.update(dict(retry_config=dict(retries=2, never_retry=['FileNotFoundError', 404])))
        pipeline = export.capture(self.repo_path, [self.pipeline.uuid]).manifest['pipelines'][0]
        retry = {block['uuid']: block['retry'] for block in pipeline['blocks']}
        self.assertEqual(retry[load.uuid]['never_retry'], ['FileNotFoundError', '404'])
        # An engine older than 0.2.14 refuses a key it does not know.
        self.assertNotIn('never_retry', retry[summary.uuid])

    def test_declared_variable_types_go_in_the_manifest(self):
        # A service took any run variable; the engine checks them with these (I-1077).
        self.chain()
        self.pipeline.variable_types = {
            'region': {'type': 'choice', 'values': ['eu', 'us'], 'required': True},
            'top': 'integer',
        }
        self.pipeline.save()

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        types = captured.manifest['pipelines'][0].get('variable_types')
        self.assertEqual(types, {
            'region': {'type': 'choice', 'values': ['eu', 'us'], 'required': True},
            'top': 'integer',
        }, f'the declarations should reach the service: {types}')

    def test_a_pipeline_without_variable_types_writes_none(self):
        self.chain()
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        self.assertNotIn('variable_types', captured.manifest['pipelines'][0],
                         'older engines read manifests without the key')

    def test_unsupported_blocks_stop_the_export_with_every_reason(self):
        load = self.add('load', 'data_loader', LOAD.format(project=self.project.name))
        self.add('sensor', 'sensor', '@sensor\ndef s(*args, **kwargs):\n    return True\n',
                 upstream=[load])

        with self.assertRaises(export.ExportError) as caught:
            export.capture(self.repo_path, [self.pipeline.uuid, 'missing_pipeline'])

        problems = '\n'.join(caught.exception.problems)
        self.assertIn('is a sensor block', problems)
        self.assertIn('missing_pipeline', problems)

    def test_a_contract_and_a_monitor_go_in_the_manifest(self):
        load, summary, _ = self.chain()
        summary.configuration = dict(contract=dict(name='regions', enforcement='warn'))
        self.pipeline.save()
        contracts = self.project / 'contracts'
        contracts.mkdir(exist_ok=True)
        self.addCleanup(shutil.rmtree, contracts, True)
        (contracts / 'regions.yaml').write_text(
            'version: 2.1.0\ncolumns:\n  region: {type: string, nullable: false}\n'
            'unique: region\n'
        )
        (self.project / 'monitors').mkdir(exist_ok=True)
        monitor = self.project / 'monitors' / f'{self.pipeline.uuid}.yaml'
        monitor.write_text(f'pipeline: {self.pipeline.uuid}\nblock: {summary.uuid}\n')
        self.addCleanup(monitor.unlink, missing_ok=True)

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        blocks = {b['uuid']: b for b in captured.manifest['pipelines'][0]['blocks']}
        contract = blocks[summary.uuid]['contract']
        self.assertEqual(
            {k: contract[k] for k in ('name', 'enforcement', 'output')},
            dict(name='regions', enforcement='warn', output=0),
        )
        self.assertEqual(contract['document']['version'], '2.1.0')
        self.assertEqual(contract['document']['unique'], ['region'])
        self.assertEqual(contract['document']['columns'][0]['name'], 'region')
        self.assertNotIn('contract', blocks[load.uuid])
        self.assertIn('checks', captured.engine_features)
        notes = '\n'.join(captured.notes)
        self.assertIn(f'block {summary.uuid}: the service checks its output against contract '
                      'regions (warn)', notes)
        self.assertIn(f'the service runs monitor {self.pipeline.uuid} after the block', notes)
        watcher = blocks[summary.uuid]['monitors'][0]
        self.assertEqual((watcher['name'], watcher['output']), (self.pipeline.uuid, 0))
        self.assertEqual(watcher['settings']['baseline'], 'previous')
        self.assertNotIn('baseline', watcher)

        # The engine builds without the checks when no block has a contract or a monitor.
        summary.configuration = dict(contract=dict(name='regions', enforcement='off'))
        self.pipeline.save()
        monitor.unlink()
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        self.assertFalse(any('contract' in b for b in captured.manifest['pipelines'][0]['blocks']))
        self.assertNotIn('checks', captured.engine_features)

    def test_a_missing_contract_or_another_version_is_refused(self):
        _, summary, _ = self.chain()
        contracts = self.project / 'contracts'
        contracts.mkdir(exist_ok=True)
        self.addCleanup(shutil.rmtree, contracts, True)
        (contracts / 'regions.yaml').write_text('version: 2.1.0\ncolumns: {region: string}\n')

        for setting, expected in [
            ('missing', 'Contract missing does not exist'),
            (dict(name='regions', version='1'), 'expects version 1 of contract regions, which '
             'is at version 2.1.0'),
            (dict(name='regions', enforcement='always'), 'must be one of fail, warn, off'),
        ]:
            summary.configuration = dict(contract=setting)
            self.pipeline.save()
            with self.assertRaises(export.ExportError) as caught:
                export.capture(self.repo_path, [self.pipeline.uuid])
            self.assertIn(expected, '\n'.join(caught.exception.problems))

        summary.configuration = dict(contract=dict(name='regions', version='2'))
        self.pipeline.save()
        self.assertIn('checks', export.capture(self.repo_path, [self.pipeline.uuid])
                      .engine_features)

    def test_model_files_the_blocks_name_and_includes_go_in_the_image(self):
        import joblib
        from sklearn.linear_model import LinearRegression

        models_dir = self.project / 'models'
        models_dir.mkdir(exist_ok=True)
        self.addCleanup(shutil.rmtree, models_dir, True)
        joblib.dump(LinearRegression().fit([[0.0], [1.0]], [0.0, 1.0]), models_dir / 'm.joblib')
        (models_dir / 'forecaster').mkdir()
        (models_dir / 'forecaster' / 'state.bin').write_bytes(b'x' * 10)
        (models_dir / 'extra.txt').write_text('computed path')
        self.add('score', 'data_loader', '''
            from mage_ai.pipeline_services.models import load_artifact

            @data_loader
            def score(*args, **kwargs):
                model = load_artifact('models/m.joblib')
                forecaster = 'models/forecaster'
                missing = 'models/not_there.bin'
                return {'prediction': float(model.predict([[2.0]])[0])}
        ''')

        captured = export.capture(
            self.repo_path, [self.pipeline.uuid], includes=['models/extra.txt'],
        )

        files = {str(p.relative_to(self.project)) for p in captured.files}
        self.assertTrue({
            'models/m.joblib', 'models/forecaster/state.bin', 'models/extra.txt',
        } <= files, files)
        self.assertNotIn('models/not_there.bin', files)
        notes = '\n'.join(captured.notes)
        self.assertIn('Included models/m.joblib', notes)
        self.assertIn('Included models/extra.txt (13 bytes), with --include.', notes)
        self.assertIn('joblib', captured.requirements)

    def test_a_model_only_rust_or_r_reads_adds_no_python_package(self):
        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        (project / 'models').mkdir()
        (project / 'models' / 'rust.onnx').write_bytes(b'onnx')
        (project / 'models' / 'python.cbm').write_bytes(b'cbm')
        (project / 'score.rs').write_text('let m = mage::onnx::model("models/rust.onnx")?;\n')
        (project / 'score.py').write_text("model = load_artifact('models/python.cbm')\n")
        capture_ = export.Capture(
            name='s', project=project, manifest={'pipelines': []},
            files={project / 'score.rs', project / 'score.py'},
        )
        problems = []

        export.artifacts._include_artifacts(capture_, [], problems)

        self.assertEqual(problems, [])
        self.assertTrue({project / 'models' / 'rust.onnx', project / 'models' / 'python.cbm'}
                        <= capture_.files)
        # ONNX Runtime is linked into the Rust program; only CatBoost is a Python package.
        self.assertEqual(capture_.artifact_modules, {'catboost'})

    def test_onnx_blocks_build_and_run_on_trixie_with_a_cxx_library(self):
        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        (project / 'rust').mkdir()
        manifest = (
            '[workspace.dependencies]\nmage-block = {{ path = ".mage/sdk", features = {} }}\n'
        )
        capture_ = export.Capture(
            name='s', project=project,
            manifest={'pipelines': [{'blocks': [{'language': 'rust'}]}]},
            rust_blocks=[('score', 'block_score')],
        )

        (project / 'rust' / 'Cargo.toml').write_text(manifest.format('["postgres"]'))
        self.assertFalse(export.image._uses_sdk_feature(capture_, 'onnx'))
        plain = export.image._dockerfile(capture_)
        self.assertIn('-slim-bookworm AS build', plain)
        self.assertNotIn('g++', plain)

        (project / 'rust' / 'Cargo.toml').write_text(manifest.format('["postgres", "onnx"]'))
        self.assertTrue(export.image._uses_sdk_feature(capture_, 'onnx'))
        onnx = export.image._dockerfile(capture_)
        self.assertIn('-slim-trixie AS build', onnx)
        self.assertIn('FROM debian:trixie-slim', onnx)
        self.assertIn('install -y --no-install-recommends g++', onnx)

    def test_each_base_platform_and_service_builds_in_its_own_cargo_target(self):
        """
        Every export cached cargo's target folder at the same place. A service on bookworm
        built after one on trixie got trixie's mage-service, which needs a newer glibc, and
        the amd64 and arm64 builds of one image shared one folder.
        """
        project = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, project, True)
        (project / 'rust').mkdir()
        manifest = (
            '[workspace.dependencies]\nmage-block = {{ path = ".mage/sdk", features = {} }}\n'
        )
        capture_ = export.Capture(
            name='s', project=project,
            manifest={'pipelines': [{'blocks': [{'language': 'rust'}]}]},
            rust_blocks=[('score', 'block_score')],
        )
        (project / 'rust' / 'Cargo.toml').write_text(manifest.format('["postgres"]'))
        plain = export.image._dockerfile(capture_)
        (project / 'rust' / 'Cargo.toml').write_text(manifest.format('["postgres", "onnx"]'))
        onnx = export.image._dockerfile(capture_)

        build_stage = plain.split('AS build', 1)[1]
        self.assertLess(build_stage.index('ARG TARGETARCH'), build_stage.index('RUN '))
        self.assertIn(
            'id=mage-service-bookworm-$TARGETARCH,target=/build/mage_service/target', plain,
        )
        self.assertIn('id=mage-service-trixie-$TARGETARCH,target=/build/mage_service/target', onnx)
        self.assertIn('id=mage-blocks-s-bookworm-$TARGETARCH,target=/build/rust/target', plain)
        self.assertIn('id=mage-blocks-s-trixie-$TARGETARCH,target=/build/rust/target', onnx)

    def test_an_include_outside_the_project_or_missing_stops_the_export(self):
        self.chain()
        with self.assertRaises(export.ExportError) as caught:
            export.capture(self.repo_path, [self.pipeline.uuid], includes=['../x', 'nope.bin'])
        problems = '\n'.join(caught.exception.problems)
        self.assertIn('--include ../x: the path is outside the project.', problems)
        self.assertIn('--include nope.bin: there is no such file or folder', problems)

    def test_exporting_again_keeps_the_env_file_local_data_and_the_git_repository(self):
        self.chain()
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(captured, str(out), force=True)
        (out / '.env').write_text('PGPASSWORD=secret\n')
        (out / '.env.staging').write_text('PGPASSWORD=other\n')
        (out / 'data').mkdir()
        (out / 'data' / 'sample.csv').write_text('a\n1\n')
        (out / 'stale.txt').write_text('from an older export')
        (out / '.env.example').write_text('OLD=\n')
        (out / '.git').mkdir()
        (out / '.git' / 'HEAD').write_text('ref: refs/heads/main\n')

        export.write(captured, str(out))

        self.assertEqual((out / '.env').read_text(), 'PGPASSWORD=secret\n')
        self.assertTrue((out / '.env.staging').is_file())
        self.assertTrue((out / 'data' / 'sample.csv').is_file())
        self.assertFalse((out / 'stale.txt').exists())
        self.assertNotIn('OLD=', (out / '.env.example').read_text())
        self.assertTrue((out / 'service.json').is_file())
        self.assertTrue((out / '.git' / 'HEAD').is_file())
        ignored = (out / '.gitignore').read_text().splitlines()
        self.assertIn('.env', ignored)
        self.assertIn('!.env.example', ignored)

    def test_the_folder_builds_for_other_platforms_and_in_ci(self):
        from unittest.mock import patch

        self.chain()
        captured = export.capture(self.repo_path, [self.pipeline.uuid], name='shop')
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(captured, str(out))

        workflow = yaml.safe_load((out / '.github' / 'workflows' / 'build-image.yml').read_text())
        image = workflow['jobs']['image']
        # Each platform builds on a runner of its own architecture; the Rust engine compiles
        # many times slower under emulation. A merge job pushes one image for both.
        self.assertEqual(
            [entry['platform'] for entry in image['strategy']['matrix']['include']],
            ['linux/amd64', 'linux/arm64'],
        )
        self.assertIn("vars.ARM_RUNNER || 'ubuntu-24.04-arm'", image['runs-on'])
        steps = {step.get('name', step.get('uses')): step for step in image['steps']}
        build = steps['Build, and push by digest when a registry is set']['with']
        self.assertEqual(build['platforms'], '${{ matrix.platform }}')
        self.assertIn("'shop'", build['tags'])
        self.assertIn('push-by-digest=true', build['outputs'])
        merge = workflow['jobs']['merge']
        self.assertIn('imagetools create', merge['steps'][-1]['run'])
        self.assertIn('.github/', (out / '.dockerignore').read_text())
        # GITHUB_TOKEN is issued for each run and cannot be saved as a secret, so pushes to
        # ghcr.io log in with it when the repository sets no registry secrets.
        login = steps['Log in to the registry']['with']
        self.assertEqual(login['username'], '${{ secrets.REGISTRY_USERNAME || github.actor }}')
        self.assertEqual(
            login['password'], '${{ secrets.REGISTRY_PASSWORD || secrets.GITHUB_TOKEN }}',
        )
        self.assertIn('docker buildx build --platform', (out / 'README.md').read_text())

        with patch.object(export.build.shutil, 'which', return_value='/usr/bin/docker'), \
                patch.object(export.build, 'native_platform', return_value='linux/amd64'):
            [built] = export.build_commands(out, 'shop')
            self.assertEqual(built[1:3], ['build', '-t'])
            [pushed] = export.build_commands(
                out, 'icr.io/team/shop:1', platforms=['linux/amd64', 'linux/arm64'], push=True,
            )
            self.assertEqual(pushed[1:], [
                'buildx', 'build', '--tag', 'icr.io/team/shop:1',
                '--platform', 'linux/amd64,linux/arm64', '--push', str(out),
            ])
            # One platform pushes with docker push, as the app shows: buildx --push on a
            # docker-container builder could not reach a registry on localhost.
            commands = export.build_commands(out, 'localhost:5000/shop:1', push=True)
            self.assertEqual([c[1:] for c in commands], [
                ['build', '-t', 'localhost:5000/shop:1', str(out)],
                ['push', 'localhost:5000/shop:1'],
            ])
            [loaded] = export.build_commands(out, 'shop', platforms=['linux/arm64'])
            self.assertIn('--load', loaded)
            # The daemon's own platform, named, still builds and pushes without buildx.
            commands = export.build_commands(
                out, 'localhost:5000/shop:1', platforms=['linux/amd64'], push=True,
            )
            self.assertEqual([c[1:] for c in commands], [
                ['build', '--platform', 'linux/amd64', '-t', 'localhost:5000/shop:1', str(out)],
                ['push', 'localhost:5000/shop:1'],
            ])
            with self.assertRaisesRegex(export.ExportError, 'Several platforms need --push'):
                export.build_commands(out, 'shop', platforms=['linux/amd64', 'linux/arm64'])
        with patch.object(export.build.shutil, 'which', return_value=None):
            with self.assertRaisesRegex(export.ExportError, 'docker is not installed'):
                export.build_commands(out, 'shop')

    def test_two_exports_are_compared_package_by_package_and_file_by_file(self):
        load, _, _ = self.chain()
        first = Path(tempfile.mkdtemp())
        second = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, first, True)
        self.addCleanup(shutil.rmtree, second, True)
        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(first),
                     force=True)

        self.assertEqual(export.compare(str(first), str(first)), ['No change.'])
        Path(load.file_path).write_text(Path(load.file_path).read_text() + '\n# changed\n')
        (Path(self.repo_path) / 'requirements.txt').write_text('tabulate\n')
        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(second),
                     force=True)

        lines = export.compare(str(first), str(second))
        relative = Path(load.file_path).relative_to(self.repo_path).as_posix()
        self.assertIn(f'  ~ {self.project.name}/{relative}', lines)
        self.assertTrue(any(line.startswith('  + tabulate==0.10.0') for line in lines), lines)
        with self.assertRaisesRegex(export.ExportError, 'no manifest.json'):
            export.compare(str(first), tempfile.gettempdir())

        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        result = CliRunner().invoke(app, ['export', 'compare', str(first), str(second)])
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn('+ tabulate==0.10.0', result.output)

    def test_a_private_index_token_stays_out_of_every_exported_file(self):
        import http.server
        import threading

        asked = []

        class NotFound(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                asked.append(self.path)
                self.send_response(404)
                self.end_headers()

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), NotFound)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        token = 'fake-index-token-4b1d'
        index = f'http://mage:{token}@127.0.0.1:{server.server_address[1]}/simple'

        self.chain()
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        with unittest.mock.patch.dict(os.environ, UV_EXTRA_INDEX_URL=index):
            export.write(captured, str(out), force=True)

        self.assertTrue((out / 'uv.lock').is_file())
        # uv asked the private index (with the token) before falling back to PyPI.
        self.assertTrue(asked)
        leaked = [
            str(path.relative_to(out)) for path in out.rglob('*')
            if path.is_file() and token.encode() in path.read_bytes()
        ]
        self.assertEqual(leaked, [])
        self.assertNotIn(token, export.report(captured))

    def test_the_build_context_holds_everything_the_image_needs(self):
        self.chain()
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)

        export.write(captured, str(out), force=True)

        for name in ('service.json', 'Dockerfile', 'compose.yaml', 'README.md', 'report.txt',
                     'requirements.txt', 'pyproject.toml', 'uv.lock', 'manifest.json'):
            self.assertTrue((out / name).is_file(), name)
        # The packages are pinned, locked for Linux with their hashes, and installed from
        # the lock.
        pyproject = (out / 'pyproject.toml').read_text()
        self.assertIn('"pandas==', pyproject)
        self.assertIn('environments = ["sys_platform == \'linux\'"]', pyproject)
        lock = (out / 'uv.lock').read_text()
        self.assertIn('name = "pandas"', lock)
        self.assertIn('hash = "sha256:', lock)
        dockerfile_text = (out / 'Dockerfile').read_text()
        self.assertIn('uv sync --locked --no-dev --no-install-project', dockerfile_text)
        self.assertNotIn('pip install --requirement', dockerfile_text)
        manifest_file = json.loads((out / 'manifest.json').read_text())
        self.assertEqual(manifest_file['platforms'], ['linux/amd64', 'linux/arm64'])
        self.assertEqual(manifest_file['locks']['uv.lock'], hashlib.sha256(
            (out / 'uv.lock').read_bytes()).hexdigest())
        self.assertIn('Dockerfile', manifest_file['files'])
        self.assertIn(f'{self.project.name}/utils/rates.py', manifest_file['files'])
        self.assertTrue((out / 'python/mage_ai/pipeline_services/runtime/worker.py').is_file())
        self.assertTrue((out / 'build/mage_service/Cargo.toml').is_file())
        self.assertFalse((out / 'build/mage_service/target').exists())
        self.assertFalse((out / 'python/mage_ai/frontend').exists())
        self.assertTrue((out / self.project.name / 'utils' / 'rates.py').is_file())
        # compose stops without a token; it defaulted to change-me, a token everyone knew.
        compose = (out / 'compose.yaml').read_text()
        self.assertIn('MAGE_SERVICE_TOKEN: ${MAGE_SERVICE_TOKEN:?', compose)
        self.assertNotIn('change-me', compose)
        dockerfile = (out / 'Dockerfile').read_text()
        self.assertIn('USER mage', dockerfile)
        self.assertIn('RUN mage-service validate', dockerfile)
        # Placeholders are all filled; the shell variables stay.
        self.assertNotIn('$', (out / 'README.md').read_text().split('## Call it')[0]
                         .replace('$(openssl', '').replace('$TOKEN', '')
                         .replace('$IBM_CLOUD_API_KEY', ''))
        manifest = json.loads((out / 'service.json').read_text())
        self.assertEqual(manifest['schema_version'], 2)

        # Deployment files for IBM Cloud and Kubernetes, named after the service.
        import yaml

        for name in ('.tekton/pipeline.yaml', '.tekton/tasks.yaml', '.tekton/listener.yaml',
                     'deploy/kubernetes.yaml'):
            documents = list(yaml.safe_load_all((out / name).read_text()))
            self.assertTrue(documents, name)
            self.assertNotIn('$name', (out / name).read_text(), name)
        kinds = {d['kind'] for d in yaml.safe_load_all((out / '.tekton/listener.yaml').read_text())}
        self.assertEqual(kinds, {'TriggerTemplate', 'TriggerBinding', 'EventListener'})
        script = out / 'deploy/ibm/code-engine.sh'
        self.assertTrue(os.access(script, os.X_OK))
        subprocess.run(['bash', '-n', str(script)], check=True)
        self.assertIn(captured.name, script.read_text())
        ignored = (out / '.dockerignore').read_text()
        self.assertIn('.env', ignored)

        # A second export to the same directory replaces the first.
        export.write(captured, str(out))
        with self.assertRaises(export.ExportError):
            other = Path(tempfile.mkdtemp())
            (other / 'unrelated.txt').write_text('keep me')
            export.write(captured, str(other))


class StartupImportsTest(ExportTestCase):
    def setUp(self):
        super().setUp()
        # Python imports sitecustomize at start-up, as it runs .pth files such as ibm_db's.
        hooks = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, hooks, True)
        (hooks / 'sitecustomize.py').write_text('import tabulate\n')
        path = os.pathsep.join(filter(None, [str(hooks), os.environ.get('PYTHONPATH')]))
        patcher = unittest.mock.patch.dict(os.environ, PYTHONPATH=path)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_a_package_loaded_at_start_up_is_not_a_requirement(self):
        self.add('load', 'data_loader', '''
            @data_loader
            def load(*args, **kwargs):
                return {'n': 1}
        ''')

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        self.assertNotIn('tabulate', captured.requirements)
        self.assertIn('pyarrow', captured.requirements)

    def test_a_module_imported_by_name_from_its_package_is_exported(self):
        # `from shop import helpers` left helpers.py and its packages out, and the service
        # failed at its first run.
        (self.project / 'helpers.py').write_text('import tabulate\n\nFACTOR = 2\n')
        self.addCleanup((self.project / 'helpers.py').unlink)
        self.add('load', 'data_loader', f'''
            from {self.project.name} import helpers
            from {self.project.name}.utils.rates import RATE
            from mage_ai.data_preparation.decorators import data_loader

            @data_loader
            def load(*args, **kwargs):
                return {{'n': helpers.FACTOR * RATE}}
        ''')

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        files = {str(p.relative_to(self.project)) for p in captured.files}
        self.assertTrue({'helpers.py', 'utils/rates.py'} <= files, files)
        self.assertIn('tabulate', captured.requirements)
        # RATE and data_loader are names, not modules: nothing about them failed.
        self.assertFalse([n for n in captured.notes if 'failed in this environment' in n])

    def test_a_submodule_imported_by_name_brings_its_package(self):
        # A package loaded only when its submodule is imported, as google.cloud.storage.
        self.add('load', 'data_loader', '''
            from xml.etree import ElementTree
            from pyarrow import parquet

            @data_loader
            def load(*args, **kwargs):
                return {'n': 1}
        ''')
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        self.assertIn('pyarrow', captured.requirements)
        self.assertFalse([n for n in captured.notes if 'failed in this environment' in n])

    def triggers(self, start_time: str):
        self.add('load', 'data_loader', '''
            @data_loader
            def load(*args, **kwargs):
                return {'n': 1}
        ''')
        folder = self.project / 'pipelines' / self.pipeline.uuid
        (folder / 'triggers.yaml').write_text(textwrap.dedent(f'''
            triggers:
            - name: nightly
              schedule_type: time
              schedule_interval: "0 2 * * *"
              start_time: {start_time}
              status: active
        '''))
        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        json.dumps(captured.manifest)
        return captured

    def test_a_triggers_start_time_goes_to_the_engine_in_its_format(self):
        # A date ended the export with a traceback, and text the server reads was refused by
        # the engine once deployed.
        for written, start in (
            ('2026-01-01', '2026-01-01T00:00:00+00:00'),
            ('"2026-01-01 06:30:00"', '2026-01-01T06:30:00+00:00'),
            ('2026-01-01 06:30:00', '2026-01-01T06:30:00+00:00'),
            ('"2026-01-01T06:30:00Z"', '2026-01-01T06:30:00+00:00'),
            ('"2026-01-01T06:30:00-06:00"', '2026-01-01T06:30:00-06:00'),
        ):
            with self.subTest(written):
                [trigger] = self.triggers(written).manifest['pipelines'][0]['triggers']
                self.assertEqual(trigger['start_time'], start)

    def test_a_start_time_that_is_no_date_names_its_trigger(self):
        with self.assertRaisesRegex(
            export.ExportError, "trigger nightly: start_time 'soon' is not a date and time"):
            self.triggers('soon')

    def test_a_block_importing_a_preloaded_package_still_requires_it(self):
        self.add('load', 'data_loader', '''
            from tabulate import tabulate

            @data_loader
            def load(*args, **kwargs):
                return {'table': tabulate([[1]])}
        ''')

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        self.assertIn('tabulate', captured.requirements)


@unittest.skipUnless(SERVICE_BINARY.is_file(), 'needs the mage-service binary (cargo build)')
class ExportedRunTest(ExportTestCase):
    def test_io_config_profiles_resolve_from_the_container_environment_like_mage(self):
        """
        A CI/CD pipeline injects POSTGRES_HOST_WAREHOUSE into the container; a block that loads
        the warehouse profile gets it as POSTGRES_HOST, as in Mage. The export copies
        io_config.yaml with its templates and never resolves them.
        """
        (self.project / 'io_config.yaml').write_text(textwrap.dedent('''
            # ===============================
            # *DEVELOPMENT*
            # ===============================
            version: 0.1.1

            warehouse:
              POSTGRES_HOST: "{{ env_var('POSTGRES_HOST_WAREHOUSE') }}"  # pragma: allowlist secret
              POSTGRES_PORT: "{{ env_var('POSTGRES_PORT_WAREHOUSE') }}"  # pragma: allowlist secret

            analytics:
              POSTGRES_HOST: "{{ env_var('POSTGRES_HOST_ANALYTICS') }}"  # pragma: allowlist secret
        '''))
        self.add('profiles', 'data_loader', '''
            from os import path

            from mage_ai.io.config import ConfigFileLoader
            from mage_ai.settings.repo import get_repo_path

            @data_loader
            def profiles(*args, **kwargs):
                config = path.join(get_repo_path(), 'io_config.yaml')
                source = ConfigFileLoader(config, 'warehouse')
                store = ConfigFileLoader(config, 'analytics')
                return {
                    'source_host': source['POSTGRES_HOST'],
                    'source_port': source['POSTGRES_PORT'],
                    'store_host': store['POSTGRES_HOST'],
                }
        ''')

        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)
        self.assertIn("env_var('POSTGRES_HOST_WAREHOUSE')",
                      (out / self.project.name / 'io_config.yaml').read_text())
        env = dict(
            os.environ,
            MAGE_SERVICE_DIR=str(out),
            MAGE_SERVICE_WORKER=str(WORKER),
            MAGE_SERVICE_PYTHON=str(Path(os.sys.executable)),
            PYTHONPATH=str(REPO),
            POSTGRES_HOST_WAREHOUSE='warehouse.db.example.com',
            POSTGRES_PORT_WAREHOUSE='31337',
            POSTGRES_HOST_ANALYTICS='features.example.internal',
        )
        result = subprocess.run(
            [str(SERVICE_BINARY), 'run', self.pipeline.uuid, '--json'],
            capture_output=True, text=True, env=env, timeout=300,
        )
        self.assertEqual(result.returncode, 0, result.stdout[-3000:] + result.stderr[-3000:])
        run = json.loads(result.stdout[result.stdout.index('{'):])
        [output] = run['blocks'][0]['outputs']
        self.assertEqual(json.loads(Path(output['path']).read_text()), {
            'source_host': 'warehouse.db.example.com',
            'source_port': '31337',
            'store_host': 'features.example.internal',
        })
        # The values are secrets: the run's log never shows them.
        self.assertNotIn('warehouse.db.example', result.stderr)

    def test_the_exported_pipeline_has_the_outputs_mage_gives(self):
        load, summary, exported = self.chain()
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        self.pipeline.execute_sync(global_vars={'rows': 9})
        expected = self.pipeline.get_block_variable(summary.uuid, 'output_0')

        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)
        env = dict(
            os.environ,
            MAGE_SERVICE_DIR=str(out),
            MAGE_SERVICE_WORKER=str(WORKER),
            MAGE_SERVICE_PYTHON=str(Path(os.sys.executable)),
            PYTHONPATH=str(REPO),
            # The blocks run as one chain, which keeps only the last block's outputs
            # unless asked to keep every block's.
            MAGE_SERVICE_KEEP_OUTPUTS='on',
        )
        result = subprocess.run(
            [str(SERVICE_BINARY), 'run', self.pipeline.uuid, '--var', 'rows=9', '--json'],
            capture_output=True, text=True, env=env, timeout=300,
        )
        self.assertEqual(result.returncode, 0, result.stdout[-3000:] + result.stderr[-3000:])
        self.assertIn('as one chain in one process of 3 blocks', result.stderr)
        run = json.loads(result.stdout[result.stdout.index('{'):])
        self.assertEqual(run['status'], 'completed')
        self.assertEqual([b['status'] for b in run['blocks']], ['completed'] * 3)
        # Each chained block has its own span; the spans follow one another.
        spans = [(b['started_at'], b['finished_at']) for b in run['blocks']]
        for (_, finished), (started, _) in zip(spans, spans[1:]):
            self.assertEqual(finished, started)
        self.assertLessEqual(spans[0][1], spans[-1][1])

        summary_output = next(b for b in run['blocks'] if b['block'] == summary.uuid)
        actual = pl.read_ipc(summary_output['outputs'][0]['path'])
        self.assertTrue(actual.equals(expected), f'{actual}\n{expected}')


class EnvironmentTest(ExportTestCase):
    def test_cloud_secret_functions_become_variables_the_service_fetches(self):
        # Every cloud's secret store, as io_config.yaml reads it.
        (self.project / 'io_config.yaml').write_text(textwrap.dedent('''
            version: 0.1.1
            default:
              POSTGRES_USER: "{{ ibm_secret_var('3f1c-9a', 'username') }}"
              POSTGRES_PASSWORD: "{{ ibm_secret_var('3f1c-9a') }}"
              MYSQL_PASSWORD: "{{ aws_secret_var('shop/mysql', False) }}"
              MSSQL_PASSWORD: "{{ azure_secret_var('mssql-password') }}"
              CLICKHOUSE_PASSWORD: "{{ gcp_secret_var('projects/p1/secrets/ch', 'password') }}"
        '''))
        self.add('load', 'data_loader', '''
            from mage_ai.io.config import ConfigFileLoader

            @data_loader
            def load(*args, **kwargs):
                ConfigFileLoader('io_config.yaml', 'default')
                return {'ok': True}
        ''')

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        variables = {v['name']: v for v in captured.manifest['environment']}
        self.assertEqual(variables['IBM_SECRET_3F1C_9A_USERNAME']['source'],
                         'ibm:3f1c-9a#username')
        self.assertEqual(variables['IBM_SECRET_3F1C_9A']['source'], 'ibm:3f1c-9a')
        self.assertTrue(variables['IBM_SECRET_3F1C_9A']['secret'])
        self.assertTrue(variables['IBM_SECRET_3F1C_9A']['required'])
        self.assertEqual(variables['AWS_SECRET_SHOP_MYSQL']['source'], 'aws:shop/mysql')
        self.assertEqual(variables['AZURE_SECRET_MSSQL_PASSWORD']['source'],
                         'azure:mssql-password')
        self.assertEqual(variables['GCP_SECRET_PROJECTS_P1_SECRETS_CH_PASSWORD']['source'],
                         'gcp:projects/p1/secrets/ch#password')
        self.assertEqual(export.compile_io_config(
            (self.project / 'io_config.yaml').read_text(), 'default',
        )['POSTGRES_USER'], {'$parts': [{'env': 'IBM_SECRET_3F1C_9A_USERNAME'}]})

    def test_the_variables_the_code_reads_are_listed_without_values(self):
        (self.project / 'io_config.yaml').write_text(textwrap.dedent('''
            version: 0.1.1
            default:
              POSTGRES_HOST: "{{ env_var('PGHOST') }}"
              POSTGRES_PASSWORD: "{{ env_var('PGPASSWORD') }}"
              API_KEY: "{{ mage_secret_var('payments api') }}"
        '''))
        self.add('load', 'data_loader', '''
            import os

            from mage_ai.io.config import ConfigFileLoader

            @data_loader
            def load(*args, **kwargs):
                region = os.getenv('AWS_REGION', 'us-east-1')
                bucket = os.environ['BUCKET']
                ConfigFileLoader('io_config.yaml', 'default')
                return {'region': region, 'bucket': bucket, 'debug': os.environ.get('DEBUG')}
        ''')

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        variables = {v['name']: v for v in captured.manifest['environment']}
        self.assertEqual(
            sorted(variables),
            ['AWS_REGION', 'BUCKET', 'DEBUG', 'MAGE_SECRET_PAYMENTS_API', 'PGHOST', 'PGPASSWORD'],
        )
        self.assertTrue(variables['BUCKET']['required'])
        self.assertFalse(variables['AWS_REGION']['required'])
        self.assertTrue(variables['PGPASSWORD']['secret'])
        self.assertTrue(variables['MAGE_SECRET_PAYMENTS_API']['secret'])
        # Connection settings in a profile the code names: required, and secret.
        self.assertTrue(variables['PGHOST']['secret'])
        self.assertTrue(variables['PGHOST']['required'])
        self.assertEqual(variables['PGHOST']['used_by'], ['io_config.yaml (default)'])

        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(captured, str(out), force=True)
        example = (out / '.env.example').read_text()
        self.assertIn('BUCKET=\n', example)
        self.assertIn('# required', example)
        self.assertIn('`PGPASSWORD` | yes | yes', (out / 'README.md').read_text())

    def test_each_profile_the_code_names_is_required_and_secret_and_others_optional(self):
        (self.project / 'io_config.yaml').write_text(textwrap.dedent('''
            # ===============================
            # *DEVELOPMENT*
            # ===============================
            version: 0.1.1

            warehouse:
              POSTGRES_DBNAME: "{{ env_var('POSTGRES_DBNAME_WAREHOUSE') }}"
              POSTGRES_HOST: "{{ env_var('POSTGRES_HOST_WAREHOUSE') }}"
              POSTGRES_PASSWORD: "{{ env_var('POSTGRES_PASSWORD_WAREHOUSE') }}"

            analytics:
              POSTGRES_HOST: "{{ env_var('POSTGRES_HOST_ANALYTICS') }}"
              POSTGRES_PORT: "{{ env_var('POSTGRES_PORT_ANALYTICS') }}"

            staging:
              POSTGRES_HOST: "{{ env_var('POSTGRES_HOST_STAGING') }}"
        '''))
        load = self.add('load', 'data_loader', '''
            from mage_ai.io.config import ConfigFileLoader

            @data_loader
            def load(*args, **kwargs):
                return ConfigFileLoader('io_config.yaml', 'warehouse')
        ''')
        self.add('save', 'data_exporter', '''
            from mage_ai.io.config import ConfigFileLoader

            @data_exporter
            def save(data, *args, **kwargs):
                ConfigFileLoader('io_config.yaml', "analytics")
        ''', upstream=[load])

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        variables = {v['name']: v for v in captured.manifest['environment']}
        for name in ('POSTGRES_DBNAME_WAREHOUSE', 'POSTGRES_HOST_WAREHOUSE',
                     'POSTGRES_PASSWORD_WAREHOUSE', 'POSTGRES_HOST_ANALYTICS',
                     'POSTGRES_PORT_ANALYTICS'):
            with self.subTest(name=name):
                self.assertTrue(variables[name]['required'])
                self.assertTrue(variables[name]['secret'])
        self.assertFalse(variables['POSTGRES_HOST_STAGING']['required'])
        self.assertTrue(variables['POSTGRES_HOST_STAGING']['secret'])
        self.assertEqual(variables['POSTGRES_PORT_ANALYTICS']['used_by'],
                         ['io_config.yaml (analytics)'])
        self.assertIn('io_config.yaml profiles no exported block names: staging',
                      '\n'.join(captured.notes))

        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(captured, str(out), force=True)
        manifest = (out / 'deploy' / 'kubernetes.yaml').read_text()
        self.assertIn('#   POSTGRES_HOST_WAREHOUSE  (required, secret)', manifest)
        self.assertIn('#   POSTGRES_HOST_STAGING  (secret)', manifest)
        self.assertIn('{name: MAGE_SERVICE_STRICT_ENV, value: "on"}', manifest)
        self.assertEqual(len(list(yaml.safe_load_all(manifest))), 3)

    def test_io_config_variables_are_left_out_when_no_block_reads_a_profile(self):
        (self.project / 'io_config.yaml').write_text(
            "default:\n  AWS_ACCESS_KEY_ID: \"{{ env_var('AWS_ACCESS_KEY_ID') }}\"\n"
        )
        self.add('load', 'data_loader', '''
            import os

            @data_loader
            def load(*args, **kwargs):
                return {'bucket': os.getenv('BUCKET')}
        ''')

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        self.assertEqual([v['name'] for v in captured.manifest['environment']], ['BUCKET'])

    def test_mage_secrets_come_from_the_environment_in_a_service(self):
        from unittest.mock import patch

        from mage_ai.data_preparation.shared.utils import get_template_vars

        secret = get_template_vars()['mage_secret_var']
        with patch.dict(os.environ, {'MAGE_SERVICE': '1', 'MAGE_SECRET_PAYMENTS_API': 'k-123'}):
            self.assertEqual(secret('payments api'), 'k-123')
            with self.assertRaisesRegex(KeyError, 'MAGE_SECRET_OTHER'):
                secret('other')


SCORE = '''
    import pandas as pd

    from mage_ai.pipeline_services.models import load_model


    @transformer
    def score(frame, *args, **kwargs):
        model = load_model('scorer', uri='models:/scorer/1')
        return frame.assign(score=model.predict(frame[['amount']]))
'''


class HelperReadsTest(ExportTestCase):
    """What blocks reach through helpers and MageML's clients goes in the image."""

    def test_sql_files_a_helper_reads_and_the_feast_clients_settings_are_found(self):
        (self.project / 'sql').mkdir()
        for name in ('a', 'b', 'c', 'd'):
            (self.project / 'sql' / f'{name}.sql').write_text(f'SELECT 1 AS {name}')
        (self.project / 'utils' / 'queries.py').write_text(textwrap.dedent('''
            from pathlib import Path

            def read_sql(path):
                return Path(path).read_text()
        '''))
        load = self.add('load', 'data_loader', '''
            from utils.queries import read_sql

            @data_loader
            def load(*args, **kwargs):
                return [read_sql('sql/a.sql'), read_sql('sql/b.sql'), read_sql('sql/c.sql'),
                        read_sql('sql/d.sql')]
        ''')
        self.add('push', 'data_exporter', '''
            from mage_ai.feature_stores.feast import FeastClient

            @data_exporter
            def push(rows, *args, **kwargs):
                with FeastClient() as feast:
                    feast.push('rows_push', rows)
        ''', upstream=[load])

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        files = {str(p.relative_to(self.project)) for p in captured.files}
        self.assertLessEqual({'sql/a.sql', 'sql/b.sql', 'sql/c.sql', 'sql/d.sql'}, files)
        self.assertIn('Included 4 files the blocks name (52 bytes): sql/a.sql, sql/b.sql, '
                      'sql/c.sql, sql/d.sql.', captured.notes)
        variables = {v['name']: v for v in captured.manifest['environment']}
        self.assertTrue(variables['FEAST_URL']['required'])
        self.assertFalse(variables['FEAST_TOKEN']['required'])
        self.assertTrue(variables['FEAST_TOKEN']['secret'])
        self.assertIn('requests', captured.requirements)


class ConditionalTest(ExportTestCase):
    """
    Conditional blocks in a service, as in Mage: a block runs when every condition attached
    to it returns True; otherwise it and the blocks downstream of it are skipped
    (condition_failed) and the run completes. A condition that raises counts as False.
    """

    def build(self):
        load = self.add('orders', 'data_loader', '''
            import pandas as pd

            @data_loader
            def load(*args, **kwargs):
                return pd.DataFrame({'amount': range(int(kwargs.get('rows', 0)))})
        ''')
        scored = self.add('scored', 'transformer', '''
            @transformer
            def score(orders, *args, **kwargs):
                return orders.assign(score=orders['amount'] * 2)
        ''', upstream=[load])
        saved = self.add('saved', 'data_exporter', '''
            @data_exporter
            def save(scored, *args, **kwargs):
                return {'saved': len(scored)}
        ''', upstream=[scored])
        idle = self.add('idle', 'transformer', '''
            @transformer
            def idle(orders, *args, **kwargs):
                return {'status': 'no_op'}
        ''', upstream=[load])
        audit = self.add('audit', 'transformer', '''
            @transformer
            def audit(orders, *args, **kwargs):
                return {'audited': True}
        ''', upstream=[load])
        self.add('has_rows', 'conditional', '''
            @condition
            def evaluate_condition(orders, *args, **kwargs) -> bool:
                return len(orders) > 0
        ''', upstream=[scored])
        self.add('no_rows', 'conditional', '''
            @condition
            def evaluate_condition(orders, *args, **kwargs) -> bool:
                return len(orders) == 0
        ''', upstream=[idle])
        self.add('broken', 'conditional', '''
            @condition
            def evaluate_condition(orders, *args, **kwargs) -> bool:
                return 1 / 0
        ''', upstream=[audit])
        return load, scored, saved, idle, audit

    def test_conditions_go_in_the_manifest_with_their_files(self):
        load, scored, saved, idle, audit = self.build()

        captured = export.capture(self.repo_path, [self.pipeline.uuid])

        pipeline = captured.manifest['pipelines'][0]
        conditions = {b['uuid']: b.get('conditions', []) for b in pipeline['blocks']}
        prefix = self.pipeline.uuid
        self.assertEqual(conditions[scored.uuid], [f'{prefix}_has_rows'])
        self.assertEqual(conditions[idle.uuid], [f'{prefix}_no_rows'])
        self.assertEqual(conditions[saved.uuid], [])
        self.assertEqual(
            sorted(c['uuid'] for c in pipeline['conditionals']),
            sorted(f'{prefix}_{n}' for n in ('broken', 'has_rows', 'no_rows')),
        )
        for conditional in pipeline['conditionals']:
            self.assertTrue((self.project / conditional['file']).is_file())

    def test_an_r_conditional_is_refused_with_what_to_do(self):
        load = self.add('orders', 'data_loader', LOAD.format(project=self.project.name))
        guarded = self.add('guarded', 'transformer', SUMMARIZE, upstream=[load])
        self.add('r_check', 'conditional', '''
            condition <- function(df, ...) nrow(df) > 0
        ''', upstream=[guarded], language='r')

        with self.assertRaises(export.ExportError) as raised:
            export.capture(self.repo_path, [self.pipeline.uuid])

        self.assertIn(
            'conditional block test_pipeline_r_check is written in r; services run conditional '
            'blocks written in Python.'.replace('test_pipeline', self.pipeline.uuid),
            '\n'.join(raised.exception.problems),
        )

    def run_service(self, rows):
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)
        env = dict(
            os.environ, MAGE_SERVICE_DIR=str(out), MAGE_SERVICE_WORKER=str(WORKER),
            MAGE_SERVICE_PYTHON=str(Path(os.sys.executable)), PYTHONPATH=str(REPO),
        )
        result = subprocess.run(
            [str(SERVICE_BINARY), 'run', self.pipeline.uuid, '--var', f'rows={rows}',
             '--json'],
            capture_output=True, text=True, env=env, timeout=300,
        )
        self.assertEqual(result.returncode, 0, result.stdout[-3000:] + result.stderr[-3000:])
        run = json.loads(result.stdout[result.stdout.index('{'):])
        return run, {b['block']: b for b in run['blocks']}, result.stderr

    @unittest.skipUnless(SERVICE_BINARY.is_file(), 'the mage-service binary is not built')
    def test_the_service_runs_the_branch_whose_condition_holds(self):
        load, scored, saved, idle, audit = self.build()
        prefix = self.pipeline.uuid

        run, blocks, log = self.run_service(rows=3)
        self.assertEqual(run['status'], 'completed')
        status = {uuid: b['status'] for uuid, b in blocks.items()}
        self.assertEqual(status, {
            load.uuid: 'completed', scored.uuid: 'completed', saved.uuid: 'completed',
            idle.uuid: 'condition_failed', audit.uuid: 'condition_failed',
        })
        self.assertEqual(blocks[idle.uuid]['error'],
                         f'Condition {prefix}_no_rows returned False.')
        self.assertEqual(blocks[audit.uuid]['error'],
                         f'Condition {prefix}_broken raised ZeroDivisionError: division by zero')
        self.assertIn('ZeroDivisionError', log)

        run, blocks, _ = self.run_service(rows=0)
        self.assertEqual(run['status'], 'completed')
        status = {uuid: b['status'] for uuid, b in blocks.items()}
        self.assertEqual(status[scored.uuid], 'condition_failed')
        self.assertEqual(status[saved.uuid], 'condition_failed')
        self.assertEqual(status[idle.uuid], 'completed')
        self.assertEqual(blocks[saved.uuid]['error'],
                         f'Upstream block {scored.uuid} was skipped by a condition.')


class ModelTest(ExportTestCase):
    def setUp(self):
        super().setUp()
        import mlflow

        use_temporary_mlflow(self, experiments=['scoring'])
        mlflow.set_experiment('scoring')

        class Doubler(mlflow.pyfunc.PythonModel):
            def predict(self, context, model_input, params=None):
                return model_input['amount'] * 2

        with mlflow.start_run() as run:
            mlflow.log_param('factor', 2)
            mlflow.log_metric('rmse', 0.125)
            mlflow.pyfunc.log_model(
                name='model', python_model=Doubler(), registered_model_name='scorer',
                pip_requirements=['pandas'],
            )
        self.run_id = run.info.run_id

    def test_a_model_the_blocks_load_is_embedded_with_its_metadata(self):
        load = self.add('load', 'data_loader', LOAD.format(project=self.project.name))
        self.add('score', 'transformer', SCORE, upstream=[load])

        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        self.assertEqual(captured.models, [('scorer', 'models:/scorer/1')])
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(captured, str(out), force=True)

        model_dir = out / 'models' / 'scorer'
        self.assertTrue((model_dir / 'artifacts' / 'MLmodel').is_file())
        metadata = json.loads((model_dir / 'mage-model.json').read_text())
        self.assertEqual(metadata['version'], '1')
        self.assertEqual(metadata['run_id'], self.run_id)
        self.assertEqual(metadata['params'], {'factor': '2'})
        self.assertEqual(metadata['metrics'], {'rmse': 0.125})
        self.assertIn('python_function', metadata['flavors'])
        manifest = json.loads((out / 'service.json').read_text())
        self.assertEqual(manifest['models'][0]['name'], 'scorer')
        self.assertEqual(manifest['models'][0]['sha256'], metadata['sha256'])
        self.assertEqual(
            json.loads((out / 'manifest.json').read_text())['models'][0]['sha256'],
            metadata['sha256'],
        )
        requirements = (out / 'requirements.txt').read_text()
        self.assertTrue('mlflow-skinny==' in requirements or 'mlflow==' in requirements)
        dockerfile = (out / 'Dockerfile').read_text()
        self.assertIn('COPY --chown=mage:mage models ./models', dockerfile)
        self.assertIn('MAGE_SERVICE_MODELS_DIR=/srv/mage-service/models', dockerfile)

        if not SERVICE_BINARY.is_file():
            return
        # The service runs the embedded model with no MLflow server.
        env = dict(
            os.environ, MAGE_SERVICE_DIR=str(out), MAGE_SERVICE_WORKER=str(WORKER),
            MAGE_SERVICE_PYTHON=os.sys.executable, PYTHONPATH=str(REPO),
            MLFLOW_TRACKING_URI='http://127.0.0.1:9/unreachable',
        )
        result = subprocess.run(
            [str(SERVICE_BINARY), 'run', self.pipeline.uuid, '--var', 'rows=3', '--json'],
            capture_output=True, text=True, env=env, timeout=300,
        )
        self.assertEqual(result.returncode, 0, result.stdout[-3000:] + result.stderr[-3000:])
        run = json.loads(result.stdout[result.stdout.index('{'):])
        scored = next(b for b in run['blocks'] if b['block'].endswith('score'))
        import pyarrow.ipc as ipc

        frame = ipc.open_file(scored['outputs'][0]['path']).read_all().to_pandas()
        self.assertEqual(frame['score'].tolist(), [0.0, 3.0, 6.0])

    def test_a_model_logged_as_a_plain_file_adds_no_mlflow(self):
        import joblib
        import mlflow

        folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, folder, True)
        joblib.dump({'factor': 2}, folder / 'model.joblib')
        with mlflow.start_run() as run:
            mlflow.log_artifact(str(folder / 'model.joblib'), artifact_path='plain')
        load = self.add('load', 'data_loader', LOAD.format(project=self.project.name))
        self.add('score', 'transformer', f'''
    import pandas as pd

    from mage_ai.pipeline_services.models import load_model


    @transformer
    def score(frame, *args, **kwargs):
        model = load_model('plain', uri='runs:/{run.info.run_id}/plain', flavor='native')
        return frame.assign(score=frame['amount'] * model['factor'])
''', upstream=[load])

        captured = export.capture(self.repo_path, [self.pipeline.uuid])
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(captured, str(out), force=True)

        self.assertTrue((out / 'models' / 'plain' / 'artifacts' / 'model.joblib').is_file())
        requirements = (out / 'requirements.txt').read_text()
        self.assertIn('joblib==', requirements)
        self.assertNotIn('mlflow', requirements)

    def test_conflicting_and_invalid_model_options_are_explained(self):
        self.add('load', 'data_loader', LOAD.format(project=self.project.name))
        with self.assertRaises(export.ExportError) as caught:
            export.capture(self.repo_path, [self.pipeline.uuid], models=['no-uri', 'bad name=x'])
        problems = '\n'.join(caught.exception.problems)
        self.assertIn('is not NAME=URI', problems)
        self.assertIn('must use letters', problems)



class RExportTest(ExportTestCase):
    R_TRANSFORM = """
        #* @transformer
        transform <- function(df_1, ...) {
          df_1
        }
    """

    def setUp(self):
        super().setUp()
        self.addCleanup(shutil.rmtree, self.project / 'r', ignore_errors=True)

    def add_r_pipeline(self):
        load = self.add('load', 'data_loader', LOAD.format(project=self.project.name))
        return self.add('r_step', 'transformer', self.R_TRANSFORM, upstream=[load], language='r')

    def test_r_blocks_export_with_their_locked_environment(self):
        self.add_r_pipeline()
        r_dir = self.project / 'r'
        r_dir.mkdir(exist_ok=True)
        (r_dir / 'rproject.toml').write_text('[project]\nname = "p"\nr_version = "4.6"\n')
        (r_dir / 'rv.lock').write_text('version = 2\nr_version = "4.6"\n')
        captured = export.capture(str(self.project), [self.pipeline.uuid], name='r-service')
        self.assertTrue(captured.needs_r)
        self.assertTrue(captured.needs_python)
        self.assertIn('polars', captured.requirements)
        out = export.write(captured, tempfile.mkdtemp(), force=True)
        self.addCleanup(shutil.rmtree, out, ignore_errors=True)
        self.assertEqual(
            (out / 'r' / 'rv.lock').read_text(), (r_dir / 'rv.lock').read_text(),
        )
        runner = out / 'python/mage_ai/data_preparation/models/block/r'
        for name in ('runner.R', 'execution.py', 'mageml/DESCRIPTION', 'mageml/NAMESPACE'):
            self.assertTrue((runner / name).is_file(), name)
        dockerfile = (out / 'Dockerfile').read_text()
        self.assertIn('-slim-trixie', dockerfile)
        self.assertIn('trixie-cran46', dockerfile)
        self.assertIn('rv sync', dockerfile)
        self.assertIn("rt.prepare(rt.r_config())", dockerfile)
        manifest = json.loads((out / 'service.json').read_text())
        languages = {b['uuid'].split('_')[-1]: b['language']
                     for b in manifest['pipelines'][0]['blocks']}
        self.assertEqual(languages['step'], 'r')

    def test_r_system_packages_are_installed_in_the_image(self):
        self.add_r_pipeline()
        r_dir = self.project / 'r'
        r_dir.mkdir(exist_ok=True)
        (r_dir / 'rproject.toml').write_text('[project]\nname = "p"\nr_version = "4.6"\n')
        (r_dir / 'rv.lock').write_text('version = 2\nr_version = "4.6"\n')
        (r_dir / 'system-packages.txt').write_text(
            '# for sf\nlibgdal-dev libgeos-dev\nlibproj-dev  # PROJ\n\nlibgdal-dev\n'
        )
        captured = export.capture(str(self.project), [self.pipeline.uuid], name='r-service')
        out = export.write(captured, tempfile.mkdtemp(), force=True)
        self.addCleanup(shutil.rmtree, out, ignore_errors=True)
        self.assertTrue((out / 'r' / 'system-packages.txt').is_file())
        dockerfile = (out / 'Dockerfile').read_text()
        self.assertIn(
            'zlib1g-dev \\\n      libgdal-dev \\\n      libgeos-dev \\\n      libproj-dev && \\',
            dockerfile,
        )
        self.assertEqual(dockerfile.count('libgdal-dev'), 1)

    def test_r_system_packages_must_be_debian_package_names(self):
        self.add_r_pipeline()
        r_dir = self.project / 'r'
        r_dir.mkdir(exist_ok=True)
        (r_dir / 'rproject.toml').write_text('[project]\nname = "p"\nr_version = "4.6"\n')
        (r_dir / 'rv.lock').write_text('version = 2\nr_version = "4.6"\n')
        (r_dir / 'system-packages.txt').write_text('libgdal-dev\n$(curl evil)\n&&rm\n')
        with self.assertRaises(export.ExportError) as caught:
            export.capture(str(self.project), [self.pipeline.uuid], name='r-service')
        self.assertIn('$(curl', str(caught.exception))
        self.assertIn('&&rm', str(caught.exception))
        self.assertNotIn('libgdal-dev,', str(caught.exception))

    def test_r_blocks_without_a_locked_environment_are_explained(self):
        self.add_r_pipeline()
        with self.assertRaises(export.ExportError) as caught:
            export.capture(str(self.project), [self.pipeline.uuid], name='r-service')
        self.assertIn('mage r init', str(caught.exception))
        (self.project / 'r').mkdir(exist_ok=True)
        (self.project / 'r' / 'rproject.toml').write_text('[project]\nname = "p"\n')
        with self.assertRaises(export.ExportError) as caught:
            export.capture(str(self.project), [self.pipeline.uuid], name='r-service')
        self.assertIn('rv.lock', str(caught.exception))

class NamedEnvironmentExportTest(ExportTestCase):
    """Services build each R and Rust environment their blocks use (ADR-0040)."""

    RUST_TRANSFORM = """
        use mage::prelude::*;

        fn transform(data: LazyFrame) -> LazyFrame {
            data
        }
    """

    def setUp(self):
        super().setUp()
        for folder in ('r', 'r_environments', 'rust', 'rust_environments'):
            self.addCleanup(shutil.rmtree, self.project / folder, ignore_errors=True)

    def r_environment(self, folder: Path, version: str = '4.6'):
        folder.mkdir(parents=True, exist_ok=True)
        (folder / 'rproject.toml').write_text(
            f'[project]\nname = "p"\nr_version = "{version}"\n')
        (folder / 'rv.lock').write_text(f'version = 2\nr_version = "{version}"\n')

    def test_r_blocks_install_and_run_in_their_named_environment(self):
        self.r_environment(self.project / 'r')
        self.r_environment(self.project / 'r_environments' / 'models')
        (self.project / 'r_environments' / 'models' / 'system-packages.txt').write_text(
            'libgdal-dev\n')
        load = self.add('load', 'data_loader', LOAD.format(project=self.project.name))
        fit = self.add('fit', 'transformer', RExportTest.R_TRANSFORM, upstream=[load],
                       language='r', configuration=dict(r_environment='models'))
        self.add('plot', 'transformer', RExportTest.R_TRANSFORM, upstream=[fit], language='r')
        captured = export.capture(str(self.project), [self.pipeline.uuid], name='r-named')
        out = export.write(captured, tempfile.mkdtemp(), force=True)
        self.addCleanup(shutil.rmtree, out, ignore_errors=True)

        manifest = json.loads((out / 'service.json').read_text())
        environments = {b['uuid'].split('_')[-1]: b['configuration'].get('r_environment')
                        for b in manifest['pipelines'][0]['blocks'] if b['language'] == 'r'}
        self.assertEqual(environments, {'fit': 'models', 'plot': None})
        for name in ('rproject.toml', 'rv.lock', 'system-packages.txt'):
            self.assertTrue((out / 'r_environments' / 'models' / name).is_file(), name)
        dockerfile = (out / 'Dockerfile').read_text()
        target = f'/srv/mage-service/{self.project.name}/r_environments/models'
        self.assertIn(f'COPY r_environments/models {target}', dockerfile)
        self.assertIn(f'cd {target} && rv sync', dockerfile)
        self.assertIn('COPY r /srv/mage-service/r', dockerfile)
        self.assertIn('libgdal-dev', dockerfile)
        self.assertIn(f"rt.r_config('/srv/mage-service/{self.project.name}', e))) for e in "
                      "[None, 'models']", dockerfile)

    def test_only_named_r_environments_need_no_default(self):
        self.r_environment(self.project / 'r_environments' / 'models')
        load = self.add('load', 'data_loader', LOAD.format(project=self.project.name))
        self.add('fit', 'transformer', RExportTest.R_TRANSFORM, upstream=[load], language='r',
                 configuration=dict(r_environment='models'))
        captured = export.capture(str(self.project), [self.pipeline.uuid], name='r-named')
        self.assertIsNone(captured.r_project)
        self.assertEqual(list(captured.r_environments), ['models'])
        dockerfile = export.image._dockerfile(captured)
        self.assertNotIn('MAGE_R_PROJECT_DIR', dockerfile)
        self.assertIn("for e in ['models']", dockerfile)

    def test_an_r_environment_the_image_cannot_run_is_explained(self):
        self.r_environment(self.project / 'r_environments' / 'old', version='4.3')
        load = self.add('load', 'data_loader', LOAD.format(project=self.project.name))
        self.add('fit', 'transformer', RExportTest.R_TRANSFORM, upstream=[load], language='r',
                 configuration=dict(r_environment='old'))
        self.add('other', 'transformer', RExportTest.R_TRANSFORM, upstream=[load],
                 language='r', configuration=dict(r_environment='gone'))
        with self.assertRaises(export.ExportError) as caught:
            export.capture(str(self.project), [self.pipeline.uuid], name='r-named')
        message = str(caught.exception)
        self.assertIn('asks for R 4.3; service images have R 4.6', message)
        self.assertIn('There is no R environment named gone', message)

    def test_rust_blocks_build_one_binary_per_environment(self):
        from mage_ai.data_preparation.models.block.rust import workspace as ws

        ws.init(str(self.project))
        ws.init(str(self.project), 'fast')
        self.pipeline.environment = dict(rust='fast')
        self.pipeline.save()
        load = self.add('load', 'data_loader', LOAD.format(project=self.project.name))
        slow = self.add('slow', 'transformer', self.RUST_TRANSFORM, upstream=[load],
                        language='rust', configuration=dict(rust_environment='default'))
        self.add('quick', 'transformer', self.RUST_TRANSFORM, upstream=[slow],
                 language='rust')
        captured = export.capture(str(self.project), [self.pipeline.uuid], name='rust-named')
        out = export.write(captured, tempfile.mkdtemp(), force=True)
        self.addCleanup(shutil.rmtree, out, ignore_errors=True)

        blocks = {b['uuid'].split('_')[-1]: b for b in json.loads(
            (out / 'service.json').read_text())['pipelines'][0]['blocks']}
        self.assertEqual(blocks['slow']['binary'], 'bin/mage-blocks')
        self.assertEqual(blocks['quick']['binary'], 'bin/mage-blocks-fast')
        self.assertEqual(blocks['quick']['configuration']['rust_environment'], 'fast')
        self.assertNotIn('rust_environment', blocks['slow']['configuration'])
        self.assertEqual(blocks['quick']['entry'], ws.crate_name(blocks['quick']['uuid'], 'fast'))
        bundle = out / 'rust_environments' / 'fast' / '.mage' / 'bundle' / 'Cargo.toml'
        self.assertIn('name = "mage-blocks-fast"', bundle.read_text())
        self.assertIn(blocks['quick']['entry'], bundle.read_text())
        self.assertNotIn(blocks['slow']['entry'], bundle.read_text())
        dockerfile = (out / 'Dockerfile').read_text()
        self.assertIn('--manifest-path rust/Cargo.toml -p mage-blocks &&', dockerfile)
        self.assertIn('--manifest-path rust_environments/fast/Cargo.toml -p mage-blocks-fast',
                      dockerfile)
        self.assertIn('cp rust_environments/fast/target/release/mage-blocks-fast '
                      '/out/bin/mage-blocks-fast', dockerfile)


class FakeDistribution:
    """A distribution that counts how often its metadata is parsed."""

    def __init__(self, root: Path, name: str, version: str, files: int):
        self.root = root
        self.name = name
        self._version = version
        self.files = [Path(name, f'module_{i}.py') for i in range(files)]
        self.parses = 0

    @property
    def metadata(self):
        self.parses += 1
        return {'Name': self.name, 'Version': self._version}

    @property
    def version(self):
        return self.metadata['Version']

    def read_text(self, filename):
        return None

    def locate_file(self, file):
        return self.root / file


class FileOwnersTest(unittest.TestCase):
    def test_each_distribution_is_read_once_and_the_first_of_a_name_owns_its_files(self):
        """
        The owner of every file read the distribution's version, which parses its METADATA:
        37,000 parses, 13 seconds per export, and 10 to 24 minutes per export test in a full
        test run, where the importlib_metadata backport lists every distribution twice.
        """
        from unittest.mock import patch

        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        first = FakeDistribution(root / 'a', 'Pandas', '3.0.6', files=50)
        shadowed = FakeDistribution(root / 'b', 'pandas', '2.3.0', files=50)
        other = FakeDistribution(root / 'a', 'polars', '2.0.1', files=10)

        with patch('importlib.metadata.distributions', return_value=[first, shadowed, other]):
            owners = export.requirements._read_file_owners()

        self.assertEqual(first.parses, 1)
        self.assertLessEqual(shadowed.parses, 1)
        self.assertEqual(other.parses, 1)
        self.assertEqual(
            owners[os.path.realpath(root / 'a' / 'Pandas' / 'module_0.py')], ('pandas', '3.0.6'),
        )
        self.assertNotIn(os.path.realpath(root / 'b' / 'pandas' / 'module_0.py'), owners)
        self.assertEqual(len(owners), 60)


    def test_files_come_from_record_without_a_stat_each(self):
        """
        dist.files checked every file of every package exists, and each path was resolved:
        6.5 seconds on a fresh server, minutes when previews read it at the same time.
        """
        from unittest.mock import patch

        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        dist = FakeDistribution(root, 'polars', '2.0.1', files=0)
        dist.read_text = lambda name: (
            'polars/__init__.py,sha256=x,10\n"polars/a,b.py",sha256=y,20\n'
            'polars-2.0.1.dist-info/METADATA,,\n../../bin/polars,,\n'
        ) if name == 'RECORD' else None

        with patch('importlib.metadata.distributions', return_value=[dist]), \
                patch('os.path.exists', side_effect=AssertionError('stat')):
            owners = export.requirements._read_file_owners()

        base = os.path.realpath(root)
        self.assertEqual(owners, {
            os.path.join(base, 'polars', '__init__.py'): ('polars', '2.0.1'),
            os.path.join(base, 'polars', 'a,b.py'): ('polars', '2.0.1'),
        })

    def test_a_file_installed_as_a_link_keeps_its_owner(self):
        """uv's symlink mode links each file to its cache; the owner is found by its folder."""
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        (root / 'cache').mkdir()
        (root / 'cache' / 'module.py').write_text('')
        (root / 'site' / 'pkg').mkdir(parents=True)
        (root / 'site' / 'pkg' / 'module.py').symlink_to(root / 'cache' / 'module.py')
        dist = FakeDistribution(root / 'site', 'pkg', '1.0', files=0)
        dist.read_text = lambda name: 'pkg/module.py,,\n' if name == 'RECORD' else None

        from unittest.mock import patch
        with patch('importlib.metadata.distributions', return_value=[dist]):
            owners = export.requirements._read_file_owners()

        loaded = str(root / 'site' / 'pkg' / 'module.py')
        self.assertEqual(owners.get(export.owner_key(loaded)), ('pkg', '1.0'))

    def test_concurrent_reads_wait_for_one(self):
        import threading
        import time
        from unittest.mock import patch

        export.requirements._owners_cache.clear()
        self.addCleanup(export.requirements._owners_cache.clear)
        reads = []

        def slow_read():
            reads.append(1)
            time.sleep(0.2)
            return {}

        with patch.object(export.requirements, '_read_file_owners', side_effect=slow_read), \
                patch.object(export.requirements, '_environment_fingerprint', return_value=('a',)):
            threads = [threading.Thread(target=export.requirements._file_owners) for _ in range(4)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

        self.assertEqual(len(reads), 1)


@unittest.skipUnless(shutil.which('cargo'), 'needs cargo')
class CargoLockTest(unittest.TestCase):
    def setUp(self):
        self.workspace = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.workspace, ignore_errors=True)
        (self.workspace / 'Cargo.toml').write_text(
            '[workspace]\nresolver = "3"\nmembers = ["blocks/*"]\n'
        )
        crate = self.workspace / 'blocks' / 'block_a'
        (crate / 'src').mkdir(parents=True)
        (crate / 'Cargo.toml').write_text(
            '[package]\nname = "block_a"\nversion = "0.1.0"\nedition = "2024"\n'
        )
        (crate / 'src' / 'main.rs').write_text('fn main() {}\n')
        self.capture = export.Capture(
            name='lock', project=self.workspace, manifest={'pipelines': []},
            rust_blocks=[('a', 'block_a')],
        )

    def test_a_stale_lock_is_updated_and_the_image_builds_locked(self):
        # A lock written before block_a existed, as when Mage built only other blocks.
        (self.workspace / 'Cargo.lock').write_text('version = 4\n')
        self.assertTrue(export.image._sync_cargo_lock(self.capture, self.workspace))
        self.assertIn('name = "block_a"', (self.workspace / 'Cargo.lock').read_text())
        self.assertIn('Cargo.lock was updated', ' '.join(self.capture.notes))
        self.capture.rust_locked = True
        self.assertIn('cargo build --release --locked --manifest-path rust/Cargo.toml '
                      '-p mage-blocks',
                      export.image._dockerfile(self.capture))

    def test_a_lock_cargo_cannot_resolve_builds_unlocked(self):
        (self.workspace / 'blocks' / 'block_a' / 'Cargo.toml').write_text(
            '[package]\nname = "block_a"\nversion = "0.1.0"\nedition = "2024"\n'
            '[dependencies]\nmissing = { path = "../nowhere" }\n'
        )
        self.assertFalse(export.image._sync_cargo_lock(self.capture, self.workspace))
        self.assertIn('could not be updated', ' '.join(self.capture.notes))
        self.assertIn('cargo build --release --manifest-path rust/Cargo.toml -p mage-blocks',
                      export.image._dockerfile(self.capture))


@unittest.skipUnless(shutil.which('cargo'), 'needs cargo')
class RustBundleTest(unittest.TestCase):
    """The service's Rust blocks become one binary that runs the block MAGE_BLOCK names."""

    def test_the_bundle_runs_each_block(self):
        from mage_ai.data_preparation.models.block.rust import source as block_source
        from mage_ai.data_preparation.models.block.rust import workspace as ws

        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        (root / 'Cargo.toml').write_text(
            '[workspace]\nresolver = "3"\nmembers = [".mage/blocks/*"]\n\n'
            '[workspace.dependencies]\nmage-block = { path = ".mage/sdk" }\n'
        )
        # A stand-in for the mage crate: main calls the block function and exits.
        sdk = root / '.mage' / 'sdk'
        (sdk / 'src').mkdir(parents=True)
        (sdk / 'Cargo.toml').write_text(
            '[package]\nname = "mage-block"\nversion = "0.1.0"\nedition = "2024"\n'
            '[lib]\nname = "mage"\n'
        )
        (sdk / 'src' / 'lib.rs').write_text(
            'pub fn main(block: fn(), _tests: Vec<()>) -> ! { block(); std::process::exit(0) }\n'
            'pub struct ChainBlock(fn());\n'
            'pub fn chain_block(block: fn(), _tests: Vec<()>) -> ChainBlock { ChainBlock(block) }\n'
            'pub fn run_chain(entries: Vec<(&\'static str, fn() -> ChainBlock)>) -> ! {\n'
            '    for (_, make) in entries { (make().0)() }\n'
            '    std::process::exit(0)\n'
            '}\n'
            'pub fn serve_jobs(entries: Vec<(&\'static str, fn() -> ChainBlock)>) -> ! {\n'
            '    for (name, make) in entries { print!("resident {name}: "); (make().0)() }\n'
            '    std::process::exit(0)\n'
            '}\n'
            'pub struct StreamBlock(fn());\n'
            'pub fn stream_block(block: fn()) -> StreamBlock { StreamBlock(block) }\n'
            'pub fn serve_stream(entries: Vec<(&\'static str, fn() -> StreamBlock)>) -> ! {\n'
            '    for (_, make) in entries { (make().0)() }\n'
            '    std::process::exit(0)\n'
            '}\n'
        )
        crates = []
        for name in ('a', 'b'):
            crate = ws.crate_name(name)
            crates.append(crate)
            directory = root / '.mage' / 'blocks' / crate
            (directory / 'src').mkdir(parents=True)
            (directory / 'Cargo.toml').write_text(ws.block_manifest(crate, ['mage-block']))
            code = f'fn helper() -> &\'static str {{ "block {name}" }}\n' \
                f'fn load_data() {{ println!("{{}}", helper()); }}\n'
            (directory / 'src' / 'main.rs').write_text(
                f'{code}include!("{block_source.MAIN_FILE}");\n'
            )
            (directory / 'src' / block_source.MAIN_FILE).write_text(
                f'{block_source.GENERATED_MARKER}\nfn main() {{\n'
                '    mage::main(load_data, vec![\n    ]);\n}\n'
            )
            export.image._block_library(directory)
        # A stream transformer: its library returns the block for mage::serve_stream.
        stream_crate = ws.crate_name('s')
        directory = root / '.mage' / 'blocks' / stream_crate
        (directory / 'src').mkdir(parents=True)
        (directory / 'Cargo.toml').write_text(ws.block_manifest(stream_crate, ['mage-block']))
        (directory / 'src' / 'main.rs').write_text(
            'fn transform() { println!("stream s"); }\n'
            f'include!("{block_source.MAIN_FILE}");\n'
        )
        (directory / 'src' / block_source.MAIN_FILE).write_text(
            block_source.generated_stream_main(
                block_source.BlockSource(code='', function='transform', tests=[]),
            )
        )
        export.image._block_library(directory)
        export.image._write_bundle(root, crates, [stream_crate])
        self.assertIn('".mage/bundle"', (root / 'Cargo.toml').read_text())
        target = root / 'target'
        subprocess.run(
            ['cargo', 'build', '-q', '-p', export.RUST_BUNDLE], cwd=root, check=True,
            env=dict(os.environ, CARGO_TARGET_DIR=str(target)),
        )
        binary = target / 'debug' / export.RUST_BUNDLE
        for name, crate in zip(('a', 'b'), crates):
            result = subprocess.run([binary, 'job'], capture_output=True, text=True,
                                    env=dict(os.environ, MAGE_BLOCK=crate))
            self.assertEqual((result.returncode, result.stdout), (0, f'block {name}\n'))
        chain = subprocess.run([binary, 'job'], capture_output=True, text=True,
                               env=dict(os.environ, MAGE_CHAIN='1'))
        self.assertEqual((chain.returncode, chain.stdout), (0, 'block a\nblock b\n'))
        resident = subprocess.run([binary], capture_output=True, text=True,
                                  env=dict(os.environ, MAGE_RESIDENT='1'))
        self.assertEqual(
            (resident.returncode, resident.stdout),
            (0, f'resident {crates[0]}: block a\nresident {crates[1]}: block b\n'),
        )
        stream = subprocess.run([binary, 'job'], capture_output=True, text=True,
                                env=dict(os.environ, MAGE_STREAM='1'))
        self.assertEqual((stream.returncode, stream.stdout), (0, 'stream s\n'))
        result = subprocess.run([binary, 'job'], capture_output=True, text=True,
                                env=dict(os.environ, MAGE_BLOCK='block_missing'))
        self.assertEqual(result.returncode, 2)
        self.assertIn('no Rust block "block_missing"', result.stderr)


class RustIoConfigTest(unittest.TestCase):
    """A Rust block's io_config profile goes into the manifest with its variables kept as
    references, which the service fills in from its environment for each run."""

    CONFIG = textwrap.dedent('''
        default:
          POSTGRES_HOST: "{{ env_var('PG_HOST') }}"
          POSTGRES_PORT: {{ env_var('PG_PORT', 5432) }}
          POSTGRES_PASSWORD: "{{ mage_secret_var('pg password') }}"
          POSTGRES_DBNAME: shop
          POSTGRES_CONNECT_TIMEOUT: 10
          POSTGRES_SCHEMA:
          URL: "postgresql://{{ env_var('PG_USER', 'mage') }}@db/shop"
        other:
          POSTGRES_HOST: elsewhere
    ''')

    def test_variables_and_secrets_become_references(self):
        self.assertEqual(export.compile_io_config(self.CONFIG, 'default'), {
            'POSTGRES_HOST': {'$parts': [{'env': 'PG_HOST'}]},
            'POSTGRES_PORT': {'$parts': [{'env': 'PG_PORT', 'default': 5432}]},
            'POSTGRES_PASSWORD': {'$parts': [{'env': 'MAGE_SECRET_PG_PASSWORD'}]},
            'POSTGRES_DBNAME': 'shop',
            'POSTGRES_CONNECT_TIMEOUT': 10,
            'URL': {'$parts': ['postgresql://', {'env': 'PG_USER', 'default': 'mage'},
                               '@db/shop']},
        })
        self.assertEqual(export.compile_io_config(self.CONFIG, 'other'),
                         {'POSTGRES_HOST': 'elsewhere'})
        self.assertIsNone(export.compile_io_config(self.CONFIG, 'missing'))

    def test_templates_a_service_cannot_fill_in_are_explained(self):
        text = 'default:\n  KEY: "{{ json_value(env_var(\'X\'), \'k\') }}"\n'
        with self.assertRaisesRegex(ValueError, 'json_value'):
            export.compile_io_config(text, 'default')
        with self.assertRaisesRegex(ValueError, 'unknown_function'):
            export.compile_io_config('default:\n  A: "{{ unknown_function() }}"\n', 'default')

    def test_only_blocks_that_read_the_profile_need_it(self):
        from types import SimpleNamespace

        with tempfile.TemporaryDirectory() as directory:
            project = Path(directory)
            (project / 'io_config.yaml').write_text('default:\n  A: "{{ json_value(1) }}"\n')
            reads = project / 'reads.rs'
            reads.write_text('fn load_data() -> Result<DataFrame> { Postgres::connect()?; }\n')
            plain = project / 'plain.rs'
            plain.write_text('fn load_data() -> Result<DataFrame> { todo!() }\n')
            block = SimpleNamespace(configuration={})
            problems = []
            self.assertIsNone(export.settings._rust_io_config(block, plain, project, problems, 'a'))
            self.assertEqual(problems, [])
            self.assertIsNone(export.settings._rust_io_config(block, reads, project, problems, 'b'))
            self.assertEqual(len(problems), 1)
            self.assertIn('json_value', problems[0])


ASK_LLM = '''
    import pandas as pd

    from mage_ai.llm import chat

    if 'data_loader' not in globals():
        from mage_ai.data_preparation.decorators import data_loader


    @data_loader
    def ask(*args, **kwargs):
        text = chat([{'role': 'user', 'content': 'Write to ana@shop.io'}],
                    model='fast', context=kwargs)
        return pd.DataFrame({'answer': [text]})
'''


class LLMExportTest(ExportTestCase):
    """An exported service serves the project's LLM gateway (llm.yaml) to its blocks."""

    def setUp(self):
        super().setUp()
        from mage_ai.tests.test_llm import _provider

        self.provider = _provider(False)
        self.addCleanup(self.provider.shutdown)
        settings = self.project / 'llm.yaml'
        settings.write_text(
            'routes:\n  fast:\n    - provider: openai\n      model: small\n'
            f'      base_url: http://127.0.0.1:{self.provider.server_port}\n'
            '      price: {input_per_million: 2.0, output_per_million: 8.0}\n'
            'redact: [email]\n'
        )
        self.addCleanup(settings.unlink)

    def test_the_settings_go_in_the_image_without_templates(self):
        self.add('ask', 'data_loader', ASK_LLM)
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)
        written = json.loads((out / 'llm.json').read_text())
        self.assertEqual(written['routes']['fast'][0]['model'], 'small')
        self.assertIn('COPY --chown=mage:mage llm.json ./llm.json',
                      (out / 'Dockerfile').read_text())

        (self.project / 'llm.yaml').write_text(
            "routes:\n  fast:\n    - provider: openai\n      model: small\n"
            "      base_url: \"{{ env_var('LLM_URL') }}\"\n"
        )
        with self.assertRaises(export.ExportError) as refused:
            export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out),
                         force=True)
        self.assertIn('api_key_env', str(refused.exception))

    @unittest.skipUnless(SERVICE_BINARY.is_file(), 'the mage-service binary is not built')
    def test_a_block_of_the_service_calls_the_gateway_it_serves(self):
        ask = self.add('ask', 'data_loader', ASK_LLM)
        out = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        data = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, data, True)
        export.write(export.capture(self.repo_path, [self.pipeline.uuid]), str(out), force=True)
        env = {k: v for k, v in os.environ.items() if not k.startswith('MAGE_LLM_')}
        env.update(
            MAGE_SERVICE_DIR=str(out),
            MAGE_SERVICE_DATA=str(data),
            MAGE_SERVICE_WORKER=str(WORKER),
            MAGE_SERVICE_PYTHON=str(Path(os.sys.executable)),
            PYTHONPATH=str(REPO),
        )
        result = subprocess.run(
            [str(SERVICE_BINARY), 'run', self.pipeline.uuid, '--json'],
            capture_output=True, text=True, env=env, timeout=300,
        )
        self.assertEqual(result.returncode, 0, result.stdout[-3000:] + result.stderr[-3000:])
        run = json.loads(result.stdout[result.stdout.index('{'):])
        self.assertEqual(run['status'], 'completed', run)
        answer = pl.read_ipc(run['blocks'][0]['outputs'][0]['path'])['answer'][0]
        # The provider saw the placeholder; the block got the address back.
        self.assertEqual(answer, 'Wrote to ana@shop.io')
        _, sent = self.provider.seen[0]
        self.assertEqual(sent['messages'][-1]['content'], 'Write to <EMAIL_1>')
        # The call is recorded with the service's run, pipeline and block.
        import sqlite3

        db = sqlite3.connect(data / 'llm' / 'llm.db')
        rows = db.execute('SELECT run, pipeline, block, cost_usd FROM llm_calls').fetchall()
        db.close()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][1:3], (self.pipeline.uuid, ask.uuid))
        self.assertAlmostEqual(rows[0][3], 0.006)
