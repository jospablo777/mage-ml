"""
Writing a capture as a build context, locking its Python packages, and comparing two
exports.
"""
import importlib.metadata
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Dict, List, Optional, Set

from .base import (
    MAGE_ROOT,
    Capture,
    ExportError,
    _digest,
    _rust_folder,
    _slug,
    export_time,
)
from .blocks import R_SYSTEM_PACKAGES
from .build import report
from .image import (
    _compose,
    _copy_mage_integrations,
    _copy_mage_python,
    _copy_rust_workspace,
    _copy_service_source,
    _dockerfile,
    _env_example,
    _readme,
    _rust_environments_used,
    _write_deploy_files,
)
from .requirements import _kept_on_export


def _write_llm_settings(capture_: Capture, out_dir: Path) -> None:
    """
    The project's llm.yaml as the engine reads it (llm.json): the service serves the LLM
    gateway to its blocks. Keys stay out of it: routes name them with api_key_env, read
    from the service's environment at each call.
    """
    import yaml

    path = capture_.project / 'llm.yaml'
    if not path.is_file():
        return
    text = path.read_text(encoding='utf-8')
    if '{{' in text or '{%' in text:
        raise ExportError([
            f'{path} uses templates, which a service cannot render: name keys with '
            'api_key_env and write the other values as they are.'
        ])
    settings = yaml.safe_load(text)
    if not isinstance(settings, dict):
        raise ExportError([f'{path} is not a mapping of routes, limits, cache and redact.'])
    (out_dir / 'llm.json').write_text(json.dumps(settings, indent=2) + '\n', encoding='utf-8')


def write(capture_: Capture, out: str, force: bool = False) -> Path:
    out_dir = Path(out).resolve()
    if out_dir.exists() and any(out_dir.iterdir()):
        if not force and not (out_dir / 'service.json').exists():
            raise ExportError([
                f'{out_dir} is not empty and holds no earlier export; choose another directory '
                'or pass --force.'
            ])
        for child in out_dir.iterdir():
            if _kept_on_export(child.name):
                continue
            if child.is_dir() and not child.is_symlink():
                shutil.rmtree(child)
            else:
                child.unlink()
    out_dir.mkdir(parents=True, exist_ok=True)

    project_out = out_dir / capture_.project.name
    for path in sorted(capture_.files):
        target = project_out / path.relative_to(capture_.project)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)
    model_requirements = _embed_models(capture_, out_dir)
    (out_dir / 'service.json').write_text(
        json.dumps(capture_.manifest, indent=2) + '\n', encoding='utf-8'
    )
    _write_llm_settings(capture_, out_dir)

    if capture_.needs_python:
        _copy_mage_python(out_dir / 'python' / 'mage_ai')
        if capture_.integration_transformers or any(
                c.get('runtime') == 'python' for _, c in capture_.integration_connectors):
            # The connectors' Python programs and the transformers' runner, the same code as
            # this MageML's.
            _copy_mage_integrations(out_dir / 'python' / 'mage_integrations')
        dependencies = [f'{name}=={version}' for name, version in capture_.requirements.items()]
        dependencies += model_requirements
        dependencies += _project_requirements(capture_, set(capture_.requirements))
        _write_python_lock(capture_, out_dir, dependencies)
    for name, merged in sorted(capture_.merged_workers.items()):
        # The exact versions of the merged workers; installed with uv pip sync.
        target = out_dir / 'workers' / name
        target.mkdir(parents=True, exist_ok=True)
        (target / 'requirements.txt').write_text(merged['resolved'], encoding='utf-8')
        (target / '.python-version').write_text(f"{merged['python']}\n", encoding='utf-8')
    for alias, worker in sorted(capture_.extra_workers.items()):
        target = out_dir / 'workers' / alias
        target.mkdir(parents=True, exist_ok=True)
        for name in ('pyproject.toml', 'uv.lock', '.python-version'):
            if (Path(worker.definition) / name).is_file():
                shutil.copy2(Path(worker.definition) / name, target / name)
    if capture_.rust_blocks:
        # The image builds every environment with --locked only when every lock allows it.
        capture_.rust_locked = all([
            _copy_rust_workspace(capture_, out_dir / _rust_folder(environment), environment)
            for environment in _rust_environments_used(capture_)
        ])
    if capture_.r_project is not None:
        (out_dir / 'r').mkdir(parents=True, exist_ok=True)
        for name in ('rproject.toml', 'rv.lock', R_SYSTEM_PACKAGES):
            if (capture_.r_project / name).is_file():
                shutil.copy2(capture_.r_project / name, out_dir / 'r' / name)
    for environment, folder in sorted(capture_.r_environments.items()):
        # Where block_environments finds it in the image: <project>/r_environments/<name>.
        target = out_dir / 'r_environments' / environment
        target.mkdir(parents=True, exist_ok=True)
        for name in ('rproject.toml', 'rv.lock', R_SYSTEM_PACKAGES):
            if (folder / name).is_file():
                shutil.copy2(folder / name, target / name)
    _copy_service_source(out_dir / 'build' / 'mage_service')
    (out_dir / 'Dockerfile').write_text(_dockerfile(capture_), encoding='utf-8')
    (out_dir / '.dockerignore').write_text(
        '**/__pycache__\n**/target\n**/.venv\ndata/\n.tekton/\n.github/\n.git/\ndeploy/\n.env\n'
        '.env.*\n'
        'uv.env\n', encoding='utf-8'
    )
    (out_dir / '.gitignore').write_text(
        '# The folder can be its own repository: export again into it and commit the diff.\n'
        '.env\n.env.*\n!.env.example\nuv.env\ndata/\n**/__pycache__/\n**/target/\n',
        encoding='utf-8',
    )
    (out_dir / 'compose.yaml').write_text(_compose(capture_), encoding='utf-8')
    (out_dir / 'README.md').write_text(_readme(capture_), encoding='utf-8')
    (out_dir / '.env.example').write_text(_env_example(capture_), encoding='utf-8')
    _write_deploy_files(capture_, out_dir)
    (out_dir / 'report.txt').write_text(report(capture_), encoding='utf-8')
    _write_manifest(capture_, out_dir)
    return out_dir



def _locked_packages(folder: Path) -> Dict[str, str]:
    """Package versions in an export's uv.lock."""
    import tomllib

    path = folder / 'uv.lock'
    if not path.is_file():
        return {}
    lock = tomllib.loads(path.read_text(encoding='utf-8'))
    return {
        package['name']: package.get('version', '')
        for package in lock.get('package', [])
        if 'version' in package
    }


# Folders of an export that hold MageML's own code; a change there is counted, not listed.
MAGEML_FOLDERS = ('python/', 'build/')


def compare(old: str, new: str) -> List[str]:
    """
    What changed between two exports, from their manifest.json and uv.lock: MageML, Python
    and uv, the Python packages, the models, and the files.
    """
    old_dir, new_dir = Path(old).resolve(), Path(new).resolve()
    manifests = []
    for folder in (old_dir, new_dir):
        path = folder / 'manifest.json'
        if not path.is_file():
            raise ExportError([
                f'{folder} has no manifest.json: export it with this MageML version first.',
            ])
        manifests.append(json.loads(path.read_text(encoding='utf-8')))
    before, after = manifests
    lines: List[str] = []

    def changed(label, a, b):
        if a != b:
            lines.append(f'{label}: {a or "-"} -> {b or "-"}')

    changed('MageML', (before.get('mageml') or {}).get('version'),
            (after.get('mageml') or {}).get('version'))
    changed('MageML commit', (before.get('mageml') or {}).get('commit'),
            (after.get('mageml') or {}).get('commit'))
    changed('Project commit', (before.get('project') or {}).get('commit'),
            (after.get('project') or {}).get('commit'))
    changed('Python', before.get('python'), after.get('python'))
    changed('uv', before.get('uv'), after.get('uv'))

    old_packages, new_packages = _locked_packages(old_dir), _locked_packages(new_dir)
    package_lines = []
    for name in sorted(set(old_packages) | set(new_packages)):
        a, b = old_packages.get(name), new_packages.get(name)
        if a == b:
            continue
        if a is None:
            package_lines.append(f'  + {name}=={b}')
        elif b is None:
            package_lines.append(f'  - {name}=={a}')
        else:
            package_lines.append(f'  ~ {name} {a} -> {b}')
    if package_lines:
        lines.append(f'Python packages ({len(package_lines)}):')
        lines.extend(package_lines)

    old_models = {m['name']: m for m in before.get('models') or []}
    new_models = {m['name']: m for m in after.get('models') or []}
    model_lines = []
    for name in sorted(set(old_models) | set(new_models)):
        a, b = old_models.get(name), new_models.get(name)
        if a is None:
            model_lines.append(f"  + {name} {b.get('uri')} (version {b.get('version') or '-'})")
        elif b is None:
            model_lines.append(f"  - {name} {a.get('uri')}")
        elif a.get('sha256') != b.get('sha256') or a.get('uri') != b.get('uri'):
            model_lines.append(
                f"  ~ {name} {a.get('uri')} version {a.get('version') or '-'} -> "
                f"{b.get('uri')} version {b.get('version') or '-'}"
            )
    if model_lines:
        lines.append(f'Models ({len(model_lines)}):')
        lines.extend(model_lines)

    old_files, new_files = before.get('files') or {}, after.get('files') or {}
    file_lines, mageml_changes = [], 0
    for path in sorted(set(old_files) | set(new_files)):
        a, b = old_files.get(path), new_files.get(path)
        if a == b or path in ('manifest.json',):
            continue
        if path.startswith(MAGEML_FOLDERS):
            mageml_changes += 1
            continue
        mark = '+' if a is None else '-' if b is None else '~'
        file_lines.append(f'  {mark} {path}')
    if file_lines:
        lines.append(f'Files ({len(file_lines)}):')
        lines.extend(file_lines)
    if mageml_changes:
        lines.append(f"MageML's code in the image: {mageml_changes} files changed.")
    return lines or ['No change.']


def _uv() -> str:
    """The uv executable: on PATH, or the uv package's."""
    found = shutil.which('uv')
    if found:
        return found
    try:
        import uv  # type: ignore

        return uv.find_uv_bin()
    except Exception:
        raise ExportError([
            'Exporting Python blocks needs uv, which locks their packages: '
            'uv pip install uv, or see https://docs.astral.sh/uv/.'
        ])


def _uv_version(uv: str) -> str:
    result = subprocess.run([uv, '--version'], capture_output=True, text=True, timeout=60)
    match = re.search(r'(\d+\.\d+\.\d+)', result.stdout)
    return match.group(1) if match else ''


def _project_requirements(capture_: Capture, pinned: Set[str]) -> List[str]:
    """
    The project's requirements.txt, folded into the service's packages: each one pinned to
    the version that ran the blocks when it is installed, so nothing in the export floats.
    Lines pip understands but uv does not (options, -r) are reported.
    """
    path = capture_.project / 'requirements.txt'
    if not path.is_file():
        return []
    requirements = []
    for raw in path.read_text(encoding='utf-8').splitlines():
        line = raw.split('#', 1)[0].strip()
        if not line:
            continue
        if line.startswith('-'):
            capture_.notes.append(
                f'requirements.txt: {line!r} is not exported; put the package in it instead.',
            )
            continue
        match = re.match(r'^([A-Za-z0-9][A-Za-z0-9_.\-]*)(\[[^\]]*\])?(.*)$', line)
        if not match:
            capture_.notes.append(f'requirements.txt: {line!r} is not a package; skipped.')
            continue
        name = match.group(1).lower().replace('_', '-')
        if name in pinned:
            continue
        rest = match.group(3).strip()
        if '==' in rest or rest.startswith('@'):
            requirements.append(line)
            continue
        try:
            version = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            capture_.notes.append(
                f'requirements.txt: {name} is not installed where MageML runs; the lock '
                f'resolves {line!r} to its newest matching version.'
            )
            requirements.append(line)
            continue
        requirements.append(f'{name}{match.group(2) or ""}=={version}')
    return requirements


def _write_python_lock(capture_: Capture, out_dir: Path, dependencies: List[str]) -> None:
    """
    pyproject.toml with the service's packages, uv.lock for Linux on amd64 and arm64, and
    requirements.txt exported from the lock. Locking reads the package index (the one uv
    is set up with: UV_INDEX_URL and the UV_INDEX_* credentials stay in the environment and
    out of every file).
    """
    python = f'{sys.version_info.major}.{sys.version_info.minor}'
    if capture_.environment is not None:
        python = capture_.environment.python
    listed = ''.join(f'  {json.dumps(d)},\n' for d in sorted(set(dependencies)))
    (out_dir / 'pyproject.toml').write_text(
        '# The Python packages of the exported service, pinned to the versions of the MageML\n'
        '# environment that ran the blocks. uv.lock holds every package with its hashes.\n'
        '[project]\n'
        f'name = "mage-service-{_slug(capture_.name)}"\n'
        'version = "0"\n'
        f'requires-python = "=={python}.*"\n'
        f'dependencies = [\n{listed}]\n\n'
        '[tool.uv]\n'
        'package = false\n'
        '# The image runs on Linux, on amd64 or arm64.\n'
        'environments = ["sys_platform == \'linux\'"]\n', encoding='utf-8'
    )
    uv = _uv()
    # MageML's own environment must not become the lock's target.
    env = {
        k: v for k, v in os.environ.items()
        if k not in ('UV_PROJECT_ENVIRONMENT', 'VIRTUAL_ENV')
    }
    # Its error is shown as text: no colors, which FORCE_COLOR turns on.
    env['NO_COLOR'] = '1'
    result = subprocess.run(
        [uv, 'lock', '--project', str(out_dir), '--python', python],
        capture_output=True, text=True, timeout=900, env=env,
    )
    if result.returncode != 0:
        raise ExportError([
            'Locking the service\'s Python packages failed (it reads the package index; '
            'offline, it cannot run). uv said:\n' + _without_secrets(result.stderr)[-3000:]
        ])
    exported = subprocess.run(
        [uv, 'export', '--project', str(out_dir), '--frozen', '--no-hashes', '--no-header',
         '--no-annotate',
         '--format', 'requirements-txt', '--output-file', str(out_dir / 'requirements.txt')],
        capture_output=True, text=True, timeout=300, env=env,
    )
    if exported.returncode != 0:
        raise ExportError(['Exporting requirements.txt from uv.lock failed: '
                           + _without_secrets(exported.stderr)[-2000:]])
    capture_.uv_version = _uv_version(uv)


def _without_secrets(text: str) -> str:
    """uv's message with credentials of index URLs blanked."""
    return re.sub(r'(https?://)[^/@\s:]+:[^/@\s]+@', r'\1***@', text)


def _git_commit(path: Path) -> Optional[str]:
    try:
        result = subprocess.run(
            ['git', '-C', str(path), 'rev-parse', 'HEAD'],
            capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    commit = result.stdout.strip()
    return commit if result.returncode == 0 and re.fullmatch(r'[0-9a-f]{40}', commit) else None


def _write_manifest(capture_: Capture, out_dir: Path) -> None:
    """
    manifest.json: what the export holds, to review the change between two exports and to
    rebuild the same image: MageML's version, the Python and uv versions, the digests of
    the locks and of every file, the models, the project's commit, the platforms and the
    build command.
    """
    files = {}
    for path in sorted(out_dir.rglob('*')):
        relative = path.relative_to(out_dir)
        if not path.is_file() or relative.parts[0] in ('data', '.git') or \
                relative.name == 'manifest.json' or _kept_on_export(relative.parts[0]):
            continue
        files[relative.as_posix()] = _digest(path)
    locks = {
        name: files[name]
        for name in ('uv.lock', 'rust/Cargo.lock', 'r/rv.lock')
        if name in files
    }
    try:
        version = importlib.metadata.version('mage-ml')
    except importlib.metadata.PackageNotFoundError:
        version = None
    python = f'{sys.version_info.major}.{sys.version_info.minor}'
    if capture_.environment is not None:
        python = capture_.environment.python
    manifest = dict(
        name=capture_.name,
        exported_at=export_time(),
        mageml=dict(version=version, commit=_git_commit(MAGE_ROOT)),
        project=dict(name=capture_.project.name, commit=_git_commit(capture_.project)),
        python=python if capture_.needs_python else None,
        uv=capture_.uv_version if capture_.needs_python else None,
        platforms=capture_.platforms,
        build=f'docker buildx build --platform {",".join(capture_.platforms)} -t <image> .',
        locks=locks,
        models=capture_.manifest.get('models') or [],
        files=files,
    )
    (out_dir / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n', encoding='utf-8')


def _installed(distribution: str) -> bool:
    try:
        importlib.metadata.version(distribution)
        return True
    except importlib.metadata.PackageNotFoundError:
        return False


def _file_requirements(artifacts: Path) -> List[str]:
    """
    The reading package of a model logged as a plain file, such as catboost for model.cbm:
    MLflow records no requirements for it.
    """
    from mage_ai.pipeline_services.models import ARTIFACT_LOADERS

    requirements = []
    for path in sorted(artifacts.rglob('*')) if artifacts.is_dir() else []:
        module = ARTIFACT_LOADERS.get(path.suffix.lower(), (None, None))[1]
        if not module:
            continue
        try:
            dist = importlib.metadata.packages_distributions().get(module, [module])[0]
            requirements.append(f'{dist}=={importlib.metadata.version(dist)}')
        except (importlib.metadata.PackageNotFoundError, IndexError):
            requirements.append(module)
    return list(dict.fromkeys(requirements))


def _embed_models(capture_: Capture, out_dir: Path) -> List[str]:
    """Downloads each model with its metadata; returns requirements the image adds."""
    from mage_ai.pipeline_services import model_export

    capture_.manifest['models'] = []
    if not capture_.models:
        return []
    problems = []
    extra: Dict[str, str] = {}
    for name, uri in capture_.models:
        try:
            metadata = model_export.download(name, uri, out_dir / 'models' / name)
        except Exception as error:
            problems.append(
                f'Model {name} ({uri}) could not be downloaded and embedded: '
                f'{model_export.explain(error, uri)}'
            )
            continue
        entry = dict(
            name=name,
            uri=uri,
            path=f'models/{name}',
            sha256=metadata['sha256'],
            version=metadata.get('version'),
            run_id=metadata.get('run_id'),
            flavors=metadata.get('flavors') or [],
            size_bytes=metadata.get('size_bytes'),
        )
        capture_.manifest['models'].append(entry)
        if name in capture_.audits:
            (out_dir / 'models' / name / 'audit.json').write_text(
                json.dumps(capture_.audits[name], indent=2) + '\n', encoding='utf-8')
            entry['audit'] = capture_.audits[name]
        shadow = capture_.challengers.get(name)
        if shadow:
            embedded = []
            for challenger in shadow['challengers']:
                label, challenger_uri = challenger['name'], challenger['uri']
                try:
                    found = model_export.download(
                        name, challenger_uri, out_dir / 'models' / name / 'challengers' / label,
                    )
                except Exception as error:
                    problems.append(
                        f'Challenger {label} of model {name} ({challenger_uri}) could not be '
                        f'downloaded and embedded: {model_export.explain(error, challenger_uri)}'
                    )
                    continue
                embedded.append(dict(name=label, uri=challenger_uri,
                                     version=found.get('version'), sha256=found['sha256']))
            rollout = shadow.get('rollout')
            if rollout and rollout['challenger'] not in {c['name'] for c in embedded}:
                problems.append(f'The rollout of model {name} names challenger '
                                f'{rollout["challenger"]}, which was not embedded.')
                rollout = None
            (out_dir / 'models' / name / 'challengers.json').write_text(
                json.dumps(
                    dict(
                        sample=shadow['sample'],
                        challengers=embedded,
                        **({'rollout': rollout} if rollout else {}),
                    ),
                    indent=2,
                )
                + '\n',
                encoding='utf-8',
            )
            entry['challengers'] = embedded
            entry['shadow_sample'] = shadow['sample']
            if rollout:
                entry['rollout'] = rollout
        requirements = metadata.get('requirements') or _file_requirements(
            out_dir / 'models' / name / 'artifacts')
        for requirement in requirements:
            match = re.match(r'^([A-Za-z0-9_.\-]+)', requirement)
            package = match.group(1).lower().replace('_', '-') if match else requirement
            if package == 'mlflow' and _installed('mlflow-skinny') and not _installed('mlflow'):
                # MLflow logs the full package; mlflow-skinny, which MageML runs with,
                # loads the same models. The full package's bounds (pyarrow<26) conflicted
                # with the blocks' packages, and the image would have held two MLflows.
                package = 'mlflow-skinny'
                requirement = f"mlflow-skinny=={importlib.metadata.version('mlflow-skinny')}"
            pinned = capture_.requirements.get(package)
            if pinned and requirement != f'{package}=={pinned}' and '==' in requirement:
                capture_.notes.append(
                    f'Model {name} was logged with {requirement}; the blocks use '
                    f'{package}=={pinned}, which the image keeps.'
                )
                continue
            if package not in capture_.requirements:
                extra[package] = requirement
        capture_.notes.append(
            f"Model {name}: version {metadata.get('version') or '-'}, run "
            f"{metadata.get('run_id') or '-'}, {metadata.get('size_bytes', 0):,} bytes."
        )
    if problems:
        raise ExportError(problems)
    # MLflow loads a model with an MLmodel file (pyfunc or its framework flavor); a model
    # logged as a plain file, such as model.cbm, loads without it.
    needs_mlflow = any(
        (out_dir / 'models' / name / 'artifacts' / 'MLmodel').is_file()
        for name, _ in capture_.models
    )
    if needs_mlflow and 'mlflow' not in extra and 'mlflow-skinny' not in capture_.requirements:
        for distribution in ('mlflow-skinny', 'mlflow'):
            try:
                extra.setdefault(
                    distribution,
                    f'{distribution}=={importlib.metadata.version(distribution)}',
                )
                break
            except importlib.metadata.PackageNotFoundError:
                continue
    return sorted(extra.values())
