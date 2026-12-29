"""
Contracts for how the fork is released and deployed.

Each test here maps to a defect that reached the fork: workloads that started
from the upstream image, publishing workflows that pointed at namespaces the
fork has no credentials for, and library calls that a dependency bump removes.
They exist so a revert fails in CI instead of in a cluster.
"""
import pathlib
import re
import unittest

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SOURCE_ROOTS = [REPO_ROOT / 'mage_ai', REPO_ROOT / 'mage_integrations']
SKIPPED_PARTS = {'frontend', 'templates', 'frontend_dist', 'frontend_dist_base_path_template'}

UPSTREAM_IMAGE = 'mageai/mageai'
# Templates and code that decide which image a deployment runs.
DEPLOYMENT_FILES = [
    'kube/app.yaml',
    'scripts/deploy/cloudformation/ecs.yaml',
    'mage_ai/cluster_manager/kubernetes/workload_manager.py',
]


def python_sources():
    for root in SOURCE_ROOTS:
        for path in root.rglob('*.py'):
            if SKIPPED_PARTS & set(path.parts):
                continue
            if 'tests' in path.parts:
                continue
            try:
                yield path, path.read_text(encoding='utf-8')
            except (UnicodeDecodeError, OSError):
                continue


class LegacyLibraryCallTest(unittest.TestCase):
    """
    Query.get became legacy in SQLAlchemy 2.0 and distutils left the standard
    library in Python 3.12. Both resolve today and disappear on the next bump.
    """

    def test_source_calls_no_legacy_query_get(self):
        pattern = re.compile(r'\.query\.get\(')
        offenders = [
            str(path.relative_to(REPO_ROOT))
            for path, text in python_sources()
            # The Weaviate client has its own query.get, unrelated to SQLAlchemy.
            if pattern.search(text) and 'weaviate' not in path.name
        ]

        self.assertEqual(offenders, [], 'use Model.get_by_id, which calls Session.get')

    def test_source_imports_no_distutils(self):
        pattern = re.compile(r'^\s*(import distutils|from distutils)', re.MULTILINE)
        offenders = [
            str(path.relative_to(REPO_ROOT))
            for path, text in python_sources()
            if pattern.search(text)
        ]

        self.assertEqual(offenders, [], 'distutils is absent from Python 3.12')

    def test_declarative_base_comes_from_the_orm_namespace(self):
        text = (REPO_ROOT / 'mage_ai/orchestration/db/models/base.py').read_text(encoding='utf-8')

        self.assertIn('from sqlalchemy.orm import declarative_base', text)
        self.assertNotIn('from sqlalchemy.ext.declarative import', text)


class DependencyCeilingTest(unittest.TestCase):
    """
    Query.from_self was removed in SQLAlchemy 2.0 while the project accepted any
    2.x or later release. A ceiling turns the next major into a lock failure.
    """

    def test_sqlalchemy_declares_a_ceiling(self):
        text = (REPO_ROOT / 'pyproject.toml').read_text(encoding='utf-8')
        requirement = re.search(r'"sqlalchemy(?P<specifier>[^"]*)"', text)

        self.assertIsNotNone(requirement)
        self.assertIn('<', requirement.group('specifier'))


class ContainerImageTest(unittest.TestCase):
    def test_deployments_do_not_reference_the_upstream_image(self):
        for name in DEPLOYMENT_FILES:
            with self.subTest(file=name):
                text = (REPO_ROOT / name).read_text(encoding='utf-8')
                self.assertNotIn(UPSTREAM_IMAGE, text)

    def test_workload_manager_reads_the_image_from_the_environment(self):
        from mage_ai.cluster_manager.constants import MAGE_CONTAINER_IMAGE_ENV_VAR

        text = (
            REPO_ROOT / 'mage_ai/cluster_manager/kubernetes/workload_manager.py'
        ).read_text(encoding='utf-8')

        self.assertEqual(MAGE_CONTAINER_IMAGE_ENV_VAR, 'MAGE_CONTAINER_IMAGE')
        self.assertIn('os.getenv(MAGE_CONTAINER_IMAGE_ENV_VAR)', text)

    def test_the_image_answers_on_every_interface(self):
        # Without the marker, `mage start` in the image answers on localhost only, and on
        # runtimes without /.dockerenv (containerd, ECS Fargate) published ports reach nothing.
        from mage_ai.server.listen import CONTAINER_ENV_VAR

        dockerfile = (REPO_ROOT / 'Dockerfile').read_text(encoding='utf-8')
        runtime = dockerfile.split('AS runtime\n', 1)[1].split('\nFROM ', 1)[0]
        self.assertRegex(runtime, rf'(?m)^(ENV |\s+){CONTAINER_ENV_VAR}=1\b')

    def test_the_frontend_stage_installs_the_yarn_it_runs(self):
        # Node images from 25 on ship no yarn, so the image stopped building on Node 26
        # ("yarn: not found", 2026-12-08); the development stage copies this stage's yarn.
        dockerfile = (REPO_ROOT / 'Dockerfile').read_text(encoding='utf-8')
        frontend = dockerfile.split('AS frontend\n', 1)[1].split('\nFROM ', 1)[0]
        install = re.search(
            r'(?m)^RUN npm install --global --prefix (/opt/yarn-v[\d.]+) yarn@([\d.]+)', frontend)
        self.assertIsNotNone(install, 'the frontend stage installs yarn with npm')
        folder, version = install.groups()
        self.assertEqual(folder, f'/opt/yarn-v{version}')
        self.assertLess(install.start(), frontend.index('yarn install'))
        self.assertIn(f'COPY --from=frontend {folder} {folder}', dockerfile)

    def test_each_stage_that_pipes_sets_pipefail(self):
        # hadolint (lint_docker_image.yml) checks each stage alone: SHELL inherited from an
        # earlier stage does not count, and DL4006 failed every pull request that changed
        # the Dockerfile.
        for name in ('Dockerfile', 'lsp.Dockerfile'):
            text = (REPO_ROOT / name).read_text(encoding='utf-8')
            for stage in re.split(r'(?m)^FROM ', text)[1:]:
                runs = re.findall(r'(?ms)^RUN .*?(?<!\\)$', stage)
                if any('|' in run.replace('||', '') for run in runs):
                    with self.subTest(file=name, stage=stage.splitlines()[0]):
                        self.assertRegex(stage, r'(?m)^SHELL \[.*"pipefail"')


class NfsClientTest(unittest.TestCase):
    """
    `nfs-common` served one caller, the Cloud Filestore mount in the startup
    script. Both were removed. Either one alone is dead weight or a broken mount.
    """

    def test_the_client_and_the_mount_stay_together(self):
        dockerfile = (REPO_ROOT / 'Dockerfile').read_text(encoding='utf-8')
        startup = (REPO_ROOT / 'scripts/run_app.sh').read_text(encoding='utf-8')

        installs_client = 'nfs-common' in dockerfile
        mounts_share = re.search(r'^\s*mount\b', startup, re.MULTILINE) is not None

        self.assertEqual(
            installs_client,
            mounts_share,
            'the startup script mounts a share without the client, or the reverse',
        )


class PublishWorkflowTest(unittest.TestCase):
    """
    Both workflows were disabled because they pushed to upstream namespaces. They run
    on manual dispatch only. The image workflow builds the image and pushes it nowhere
    until an account and registry are chosen; the distribution workflow publishes the
    fork's packages.
    """

    def workflow(self, name):
        path = REPO_ROOT / '.github/workflows' / name
        return path.read_text(encoding='utf-8'), yaml.safe_load(path.read_text(encoding='utf-8'))

    def assert_manual_only(self, workflow):
        # `on` parses as the boolean True.
        triggers = workflow[True]
        self.assertIn('workflow_dispatch', triggers)
        self.assertNotIn('push', triggers)

    def test_image_workflow_builds_and_pushes_nothing(self):
        text, workflow = self.workflow('publish_docker_image.yml')

        self.assertNotIn(UPSTREAM_IMAGE, text)
        self.assertNotIn('login-action', text)
        self.assertNotIn('packages', workflow.get('permissions', {}))
        steps = [step for job in workflow['jobs'].values() for step in job['steps']]
        builds = [step for step in steps if 'build-push-action' in step.get('uses', '')]
        self.assertTrue(builds)
        self.assertTrue(all(step['with']['push'] is False for step in builds))
        self.assertFalse(any('docker push' in step.get('run', '') for step in steps))
        self.assert_manual_only(workflow)

    def test_release_workflow_builds_from_the_tag_and_publishes_only_on_request(self):
        text, workflow = self.workflow('release.yml')

        self.assert_manual_only(workflow)
        self.assertIn('--no-sources', text)
        self.assertIn('--release --locked', text)
        self.assertNotIn('--clobber', text)
        publish_if = workflow['jobs']['publish']['if']
        self.assertIn('inputs.publish', publish_if)
        for job in ('contract', 'qualify', 'sbom'):
            self.assertIn(f"needs.{job}.result == 'success'", publish_if)
        # PyPI only after the release is published, by trusted publishing: no stored token.
        pypi = workflow['jobs']['pypi']
        self.assertIn('publish', pypi['needs'])
        self.assertEqual(pypi['environment']['name'], 'pypi-${{ matrix.package }}')
        self.assertEqual(sorted(pypi['strategy']['matrix']['package']), [
            'column-atlas-native', 'mage-integrations', 'mage-ml', 'mageml-cli', 'mageml-engine',
            'mageml-singer-python'])
        self.assertEqual(pypi['permissions'], {'id-token': 'write'})
        self.assertNotIn('secrets.', str(pypi))
        self.assertNotIn('password', str(pypi))
        self.assertEqual(workflow['permissions'], {'contents': 'read'})
        uses = [step['uses'] for job in workflow['jobs'].values()
                for step in job.get('steps', []) if 'uses' in step]
        self.assertTrue(uses)
        for action in uses:
            self.assertRegex(action, r'@[0-9a-f]{40}$', 'actions are pinned to commits')

    def test_jobs_after_a_skippable_job_say_when_they_run(self):
        # GitHub skips a job when any job before it, directly needed or not, was skipped,
        # unless its condition overrides that (!cancelled() or always()). `reused` is skipped
        # when nothing is reused, and the release published nothing (I-815).
        _, workflow = self.workflow('release.yml')
        jobs = workflow['jobs']

        def needs(name):
            value = jobs[name].get('needs', [])
            return [value] if isinstance(value, str) else value

        def before(name):
            found = set()
            pending = list(needs(name))
            while pending:
                job = pending.pop()
                if job not in found:
                    found.add(job)
                    pending.extend(needs(job))
            return found

        skippable = {name for name, job in jobs.items() if 'if' in job}
        for name, job in jobs.items():
            if before(name) & skippable:
                condition = str(job.get('if', ''))
                self.assertTrue('!cancelled()' in condition or 'always()' in condition,
                                f'{name} runs after a job that can be skipped: {condition!r}')
        self.assertIn('publish', before('pypi') & before('pages'))

    def test_a_job_that_runs_after_a_skipped_job_refuses_a_cancelled_one(self):
        # !cancelled() lets a job run after a skipped one, and its other conditions must then
        # refuse every result but success and skipped. Qualify refused only 'failure': GitHub
        # cancels a job that waits 15 minutes for a macOS runner, and the release qualified
        # and offered to publish without the macOS mageml-cli wheel.
        _, workflow = self.workflow('release.yml')
        for name, job in workflow['jobs'].items():
            condition = str(job.get('if', ''))
            if '!cancelled()' not in condition or 'contains(needs.*.result' not in condition:
                continue
            for result in ('failure', 'cancelled'):
                self.assertIn(f"!contains(needs.*.result, '{result}')", condition, name)

    def test_every_wheel_is_there_before_qualifying_and_publishing(self):
        _, workflow = self.workflow('release.yml')
        for name in ('qualify', 'publish'):
            commands = [str(step.get('run', '')) for step in workflow['jobs'][name]['steps']]
            check = next(i for i, c in enumerate(commands) if 'complete_wheels.py' in c)
            self.assertTrue(all('release-wheels' not in c for c in commands[:check]), name)

    def test_the_release_neither_restores_nor_saves_a_cache(self):
        """A cache saved under a release tag serves no later run, and a release built from a
        restored cache ships what the cache held (I-820)."""
        _, workflow = self.workflow('release.yml')
        for name, job in workflow['jobs'].items():
            for step in job.get('steps', []):
                uses = step.get('uses', '')
                self.assertFalse(uses.startswith(('actions/cache', 'Swatinem/rust-cache')),
                                 f'{name}: {uses}')
                if uses.startswith('astral-sh/setup-uv'):
                    self.assertIs(step.get('with', {}).get('enable-cache'), False, name)
                if uses.startswith('actions/setup-node'):
                    self.assertIs(step.get('with', {}).get('package-manager-cache'), False, name)
                    self.assertNotIn('cache', step.get('with', {}), name)

    def test_release_assets_are_attested_with_their_sboms(self):
        _, workflow = self.workflow('release.yml')
        publish = workflow['jobs']['publish']

        self.assertIn('sbom', publish['needs'])
        # Signing needs an OIDC token; nothing else is added to what publishing had.
        self.assertEqual(publish['permissions'], {
            'attestations': 'write', 'contents': 'write', 'id-token': 'write',
        })
        attests = [step for step in publish['steps'] if 'actions/attest@' in step.get('uses', '')]
        subjects = [step['with']['subject-path'] for step in attests]
        self.assertIn('release-assets/*.whl', subjects[0])
        self.assertNotIn('sbom-path', attests[0]['with'])
        self.assertEqual(subjects[1], 'release-assets/mage_ml-*.whl')
        # Each native wheel with the SBOM of its own platform's crates.
        native = [step['name'] for step in attests[2:]]
        self.assertEqual(sorted(native), sorted(
            f'Attest the SBOM of {package} ({platform})'
            for package in ('mageml-engine', 'column-atlas-native')
            for platform in ('linux-x86_64', 'linux-aarch64', 'macos-arm64')
        ))
        self.assertTrue(all('sbom-path' in step['with'] for step in attests[1:]))
        self.assertTrue(all(step['if'].startswith('steps.subjects.outputs.')
                            for step in attests[2:]))
        # Attested before the draft: a failed attestation publishes nothing.
        names = [step.get('name', step.get('uses')) for step in publish['steps']]
        self.assertLess(names.index('Attest the build provenance of the assets'),
                        names.index('Draft the release, upload and verify the assets'))


class UvVersionTest(unittest.TestCase):
    """
    The image, the workflows, and the audit resolve dependencies with uv. A split
    between them resolves different versions than the ones CI validated.
    """

    def test_every_pin_matches_the_image(self):
        dockerfile = (REPO_ROOT / 'Dockerfile').read_text(encoding='utf-8')
        image_version = re.search(r'ghcr\.io/astral-sh/uv:(?P<version>[\d.]+)', dockerfile)

        self.assertIsNotNone(image_version)
        version = image_version.group('version')

        for name in ['build_and_test.yml', 'dependency_audit.yml', 'fault_soak.yml',
                     'release.yml', 'website.yml']:
            with self.subTest(workflow=name):
                text = (REPO_ROOT / '.github/workflows' / name).read_text(encoding='utf-8')
                pins = set(re.findall(r'uv==(?P<version>[\d.]+)', text))
                pins.update(re.findall(r'''UV_VERSION: ["'](?P<version>[\d.]+)["']''', text))
                pins.discard('${{ env.UV_VERSION }}')

                self.assertTrue(pins, 'no uv version pinned in %s' % name)
                self.assertEqual(pins, {version})


class RVersionTest(unittest.TestCase):
    """
    The image and the integration tests install rv and R 4.6, the R version of the
    projects that mage r init creates.
    """

    def test_rv_and_r_versions_match(self):
        from mage_ai.data_preparation.models.block.r.runtime import DEFAULT_R_VERSION

        dockerfile = (REPO_ROOT / 'Dockerfile').read_text(encoding='utf-8')
        workflow = (REPO_ROOT / '.github/workflows/build_and_test.yml').read_text(
            encoding='utf-8',
        )
        test_environment = (REPO_ROOT / 'integration_tests/r_env/rproject.toml').read_text(
            encoding='utf-8',
        )

        image_rv = re.search(r'ARG RV_VERSION=(?P<version>[\d.]+)', dockerfile)
        workflow_rv = re.search(r'RV_VERSION: "(?P<version>[\d.]+)"', workflow)
        self.assertIsNotNone(image_rv)
        self.assertIsNotNone(workflow_rv)
        self.assertEqual(image_rv.group('version'), workflow_rv.group('version'))

        r_minor = DEFAULT_R_VERSION.replace('.', '')
        self.assertIn(f'trixie-cran{r_minor}/', dockerfile)
        self.assertIn(f'r-version: "{DEFAULT_R_VERSION}"', workflow)
        self.assertIn(f'r_version = "{DEFAULT_R_VERSION}"', test_environment)


class IntegrationGroupsTest(unittest.TestCase):
    """
    Each folder of integration tests (and each benchmark file) runs in exactly one group of
    the integration job: a group split in two (CI1) or a new folder must not drop tests or
    run them twice.
    """

    # Run by steps of their own, or only on request.
    OUTSIDE_GROUPS = {
        'integration_tests/gateway': 'the soak job, make test-gateway',
        'integration_tests/soak': 'the soak job',
        'integration_tests/spark': 'the ML group, its Spark step',
        'integration_tests/benchmark/test_worker_merge_benchmark.py':
            'only with MAGE_TEST_WORKER_BENCHMARK=1',
    }

    def test_a_change_to_a_script_the_jobs_run_starts_a_run(self):
        """scripts/ci/ was not in the push paths: a fix to a CI script ran nowhere (I-1038)."""
        import fnmatch

        import yaml

        text = (REPO_ROOT / '.github/workflows/build_and_test.yml').read_text(encoding='utf-8')
        triggers = yaml.safe_load(text)[True]
        scripts = {m.rstrip('.') for m in re.findall(r'scripts/[A-Za-z0-9_./-]+', text)}
        scripts = {s for s in scripts if (REPO_ROOT / s).is_file()}
        self.assertIn('scripts/ci/wait_for_artifact.sh', scripts)
        for event in ('push', 'pull_request'):
            paths = triggers[event]['paths']
            for script in sorted(scripts):
                with self.subTest(event=event, script=script):
                    self.assertTrue(
                        any(fnmatch.fnmatch(script, pattern.replace('**', '*'))
                            for pattern in paths),
                        f'{script} is not under the {event} paths',
                    )

    def test_a_step_that_downloads_from_outside_github_has_a_time_limit(self):
        """A stalled download in Set up R held a job 58 minutes, then 15 more in apt-get,
        toward its 180-minute limit, and the next run waited behind it (I-1039)."""
        import yaml

        workflow = yaml.safe_load(
            (REPO_ROOT / '.github/workflows/build_and_test.yml').read_text(encoding='utf-8'))
        checked = 0
        for job_name, job in workflow['jobs'].items():
            for step in job.get('steps', []):
                text = f"{step.get('run') or ''}{step.get('uses') or ''}"
                if 'apt-get install' in text or 'r-lib/actions/setup-r' in text:
                    checked += 1
                    with self.subTest(job=job_name, step=step.get('name')):
                        self.assertIn('timeout-minutes', step)
        self.assertGreaterEqual(checked, 8)

    def test_actions_from_outside_github_are_pinned_to_a_commit(self):
        # A tag can be moved to other code (tj-actions/changed-files in 2025 printed the
        # runners' secrets); the Docker lint ran it with write access to pull requests.
        # Dependabot updates the pins and the tag after them.
        pattern = re.compile(r'^\s*(?:-\s*)?uses:\s*([^\s#]+)', re.MULTILINE)
        for path in sorted((REPO_ROOT / '.github/workflows').glob('*.yml')):
            for action in pattern.findall(path.read_text(encoding='utf-8')):
                if action.startswith(('actions/', 'github/', './')):
                    continue
                with self.subTest(workflow=path.name, action=action):
                    self.assertRegex(action, r'@[0-9a-f]{40}$')

    def test_the_linux_campaign_runs_the_groups_ci_runs(self):
        """scripts/linux/campaign.py reads the workflow's groups: each has what it uses."""
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            'campaign', REPO_ROOT / 'scripts' / 'linux' / 'campaign.py')
        campaign = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(campaign)
        groups = campaign.integration_groups()
        self.assertIn('sql', [g['id'] for g in groups])
        for group in groups:
            with self.subTest(group['id']):
                self.assertTrue(group.get('name'))
                self.assertTrue(group.get('tests') or group['id'] == 'soak')
        # The SQL group's two passes, as CI runs them: the SQL Server modules Babelfish
        # cannot run are left out, then run on SQL Server; without them the campaign's SQL
        # step failed on skips CI never has.
        deselected, environment, tests = campaign.sql_server_pass()
        self.assertIn('integration_tests/mssql/test_singer_log_based.py', deselected)
        self.assertEqual(environment['MAGE_TEST_MSSQL_SERVICE'], 'sqlserver')
        self.assertEqual(tests, 'integration_tests/mssql')
        # And the job's environment and engine: the debug engine's binary alone passed the
        # S3 source's memory bound, and Azure and the Python fallback's parity skipped.
        self.assertEqual(campaign.integration_env()['MAGE_CHECK_PYTHON_FALLBACK'], '1')
        self.assertIn('MAGE_TEST_AZURE_CONNECTION', campaign.integration_env())
        self.assertIn('streaming', campaign.release_engine_groups())

    def test_every_folder_runs_in_one_group(self):
        import yaml

        workflow = yaml.safe_load((REPO_ROOT / '.github/workflows/build_and_test.yml')
                                  .read_text(encoding='utf-8'))
        groups = workflow['jobs']['integration']['strategy']['matrix']['include']
        owners = {}
        for group in groups:
            for path in (group.get('tests') or '').split():
                owners.setdefault(path.rstrip('/'), []).append(group['id'])
        root = REPO_ROOT / 'integration_tests'
        units = []
        for folder in sorted(p for p in root.iterdir() if p.is_dir()):
            if not any(folder.rglob('test_*.py')):
                continue
            if folder.name == 'benchmark':
                units += [f'integration_tests/benchmark/{f.name}'
                          for f in sorted(folder.glob('test_*.py'))]
            else:
                units.append(f'integration_tests/{folder.name}')
        for unit in units:
            with self.subTest(unit):
                if unit in self.OUTSIDE_GROUPS:
                    self.assertNotIn(unit, owners)
                else:
                    self.assertEqual(len(owners.get(unit, [])), 1,
                                     f'{unit} runs in {owners.get(unit, [])}')


class RustVersionTest(unittest.TestCase):
    """
    The ColumnAtlas extension compiles with one Rust version in local builds, the image
    and CI.
    """

    def test_every_rust_project_pins_the_same_toolchain(self):
        """
        A project without rust-toolchain.toml builds with whatever stable the machine has:
        the CLI's clippy ran 1.100 on a CI runner, and a lint new in it failed the job.
        """
        roots = ['rust/column_atlas', 'rust/mageml_cli', 'mage_ai/pipeline_services/service',
                 'mage_ai/data_preparation/models/block/rust/sdk']
        workflow = (REPO_ROOT / '.github/workflows/build_and_test.yml').read_text(
            encoding='utf-8')
        ci = re.search(r'RUST_VERSION: "(?P<version>[\d.]+)"', workflow).group('version')
        for root in roots:
            with self.subTest(root):
                toolchain = REPO_ROOT / root / 'rust-toolchain.toml'
                self.assertTrue(toolchain.is_file(), f'{root} has no rust-toolchain.toml')
                channel = re.search(r'channel = "(?P<version>[\d.]+)"',
                                    toolchain.read_text(encoding='utf-8')).group('version')
                self.assertEqual(channel, ci, root)

    def test_the_packages_uv_builds_pin_no_components(self):
        """
        uv sync builds ColumnAtlas and the mage command at once. With clippy in their
        rust-toolchain.toml, both rustup processes added it to the same toolchain and the
        build failed on every runner without it (I-1026).
        """
        for root in ('rust/column_atlas', 'rust/mageml_cli'):
            with self.subTest(root):
                toolchain = (REPO_ROOT / root / 'rust-toolchain.toml').read_text(
                    encoding='utf-8')
                self.assertNotRegex(toolchain, r'(?m)^components\s*=')

    def test_rust_versions_match(self):
        toolchain = (REPO_ROOT / 'rust/column_atlas/rust-toolchain.toml').read_text(
            encoding='utf-8',
        )
        dockerfile = (REPO_ROOT / 'Dockerfile').read_text(encoding='utf-8')
        workflow = (REPO_ROOT / '.github/workflows/build_and_test.yml').read_text(
            encoding='utf-8',
        )

        version = re.search(r'channel = "(?P<version>[\d.]+)"', toolchain).group('version')
        image = re.search(r'ARG RUST_VERSION=(?P<version>[\d.]+)', dockerfile)
        ci = re.search(r'RUST_VERSION: "(?P<version>[\d.]+)"', workflow)
        soak = re.search(r'RUST_VERSION: "(?P<version>[\d.]+)"', (
            REPO_ROOT / '.github/workflows/fault_soak.yml').read_text(encoding='utf-8'))

        self.assertIsNotNone(image)
        self.assertIsNotNone(ci)
        self.assertIsNotNone(soak)
        self.assertEqual(image.group('version'), version)
        self.assertEqual(ci.group('version'), version)
        self.assertEqual(soak.group('version'), version)
        # The image builds the extension next to the rest of the workspace.
        self.assertIn('COPY rust ./rust', dockerfile)


class DependencyUpdateTest(unittest.TestCase):
    def test_dependabot_covers_every_lockfile(self):
        config = yaml.safe_load((REPO_ROOT / '.github/dependabot.yml').read_text(encoding='utf-8'))
        directories = set()
        for update in config['updates']:
            directories.update(update.get('directories', []))
            if update.get('directory'):
                directories.add(update['directory'])

        ecosystems = {update['package-ecosystem'] for update in config['updates']}
        self.assertEqual(ecosystems, {'uv', 'npm', 'github-actions', 'docker', 'cargo'})
        self.assertIn('/rust/column_atlas', directories)

        for lockfile in REPO_ROOT.glob('runtimes/*/uv.lock'):
            with self.subTest(runtime=lockfile.parent.name):
                self.assertIn('/%s' % lockfile.parent.relative_to(REPO_ROOT), directories)


class IntegrationPythonTest(unittest.TestCase):
    """
    CI's integration groups ran on Python 3.12 only. A weekly run, and one started by hand
    before a release, runs them on 3.14; pushes stay on 3.12, where the cost pays (the
    unit suite runs on both, and the release qualifies both).
    """

    def setUp(self):
        self.workflow = yaml.safe_load(
            (REPO_ROOT / '.github/workflows/build_and_test.yml').read_text(encoding='utf-8'))
        self.triggers = self.workflow[True]

    def test_a_weekly_run_and_a_run_by_hand_can_choose_314(self):
        self.assertEqual(len(self.triggers['schedule']), 1)
        choice = self.triggers['workflow_dispatch']['inputs']['integration_python']
        self.assertEqual(choice['type'], 'choice')
        self.assertEqual(choice['options'], ['3.12', '3.14'])
        self.assertEqual(choice['default'], '3.12')

    def test_the_integration_groups_take_that_python(self):
        job = self.workflow['jobs']['integration']
        setups = [step for step in job['steps']
                  if 'actions/setup-python' in (step.get('uses') or '')]
        self.assertEqual(len(setups), 1)
        version = setups[0]['with']['python-version']
        self.assertIn("github.event_name == 'schedule' && '3.14'", version)
        self.assertIn('inputs.integration_python', version)
        self.assertIn('3.14', job['name'])

    def test_the_environment_is_built_and_checked_on_that_python(self):
        # uv picks its interpreter by its own order (managed Pythons first), not the one
        # setup-python put on PATH: a "(Python 3.14)" job could have run on 3.12.
        steps = self.workflow['jobs']['integration']['steps']
        names = [step.get('name') for step in steps]
        setup = next(step for step in steps
                     if 'actions/setup-python' in (step.get('uses') or ''))
        python = setup['with']['python-version']
        sync = steps[names.index('Install dependencies')]
        self.assertEqual(sync['env']['UV_PYTHON'], python)
        check = steps[names.index('The environment runs the chosen Python')]
        self.assertEqual(check['env']['WANTED'], python)
        self.assertIn('.venv/bin/python', check['run'])
        self.assertLess(names.index('Install dependencies'),
                        names.index('The environment runs the chosen Python'))

    def test_pushes_keep_312_elsewhere(self):
        for name, job in self.workflow['jobs'].items():
            if name in ('integration', 'test_backend'):
                continue
            for step in job.get('steps', []):
                if 'actions/setup-python' in (step.get('uses') or ''):
                    with self.subTest(job=name):
                        self.assertEqual(step['with']['python-version'], '3.12')


class HelmChartTest(unittest.TestCase):
    """
    The documented Kubernetes path: upstream Mage's chart with a MageML image. The weekly
    container validation installs the chart at the version the Helm page names, with the
    image it built, and fails with the pods' logs when the server does not come up.
    """

    def setUp(self):
        self.workflow = yaml.safe_load(
            (REPO_ROOT / '.github/workflows/trivy.yml').read_text(encoding='utf-8'))
        self.steps = self.workflow['jobs']['build']['steps']
        self.step = next(step for step in self.steps
                         if step.get('name') == "Upstream's Helm chart runs the image")

    def test_the_tested_chart_version_is_the_documented_one(self):
        version = self.step['env']['CHART_VERSION']
        self.assertRegex(version, r'^\d+\.\d+\.\d+$')
        page = (REPO_ROOT / 'docs/production/deploying-to-cloud/using-helm.mdx').read_text(
            encoding='utf-8')
        self.assertIn(f'--version {version}', page)
        self.assertIn(f'chart version {version}', page)

    def test_the_chart_runs_the_built_image_without_a_pull(self):
        run = self.step['run']
        self.assertIn('kind load docker-image', run)
        self.assertIn('image.pullPolicy=Never', run)
        self.assertIn('${{ github.sha }}', run)

    def test_a_failed_rollout_prints_why(self):
        run = self.step['run']
        self.assertIn('kubectl rollout status', run)
        self.assertIn('kubectl describe pods', run)
        self.assertIn('--previous', run)
        # A pod the liveness probe restarted came up late: a failure too.
        self.assertIn('restartCount', run)
        self.assertIn('/api/status', run)


class RustBlocksCacheTest(unittest.TestCase):
    def test_a_build_that_stopped_halfway_is_not_saved_as_the_complete_one(self):
        # Under the full key, the runs after it restored it as an exact hit, compiled what
        # was missing (DuckDB) every time and never saved it.
        import yaml

        workflow = yaml.safe_load(
            (REPO_ROOT / '.github/workflows/build_and_test.yml').read_text(encoding='utf-8'))
        steps = [step for job in workflow['jobs'].values() for step in job.get('steps') or []]
        save = [s for s in steps if s.get('name') == "Save the Rust blocks' build directory"
                and 'cache/save' in s.get('uses', '') and '!cancelled()' in str(s.get('if'))]
        self.assertEqual(len(save), 1)
        self.assertIn("steps.rust-warm.outcome != 'success' && format('-partial-{0}'",
                      save[0]['with']['key'])
        self.assertEqual(len([s for s in steps if s.get('id') == 'rust-warm']), 1)


if __name__ == '__main__':
    unittest.main()
