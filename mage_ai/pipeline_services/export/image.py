"""
The image's files: Dockerfile, compose.yaml, README, deploy files, and the Rust and R parts
copied into the build context.
"""
import os
import re
import shutil
import string
import subprocess
import sys
from pathlib import Path
from typing import Iterable, List, Optional

from .base import (
    MAGE_DATA_SUFFIXES,
    MAGE_EXCLUDED_DIRS,
    MAGE_EXCLUDED_PATHS,
    MAGE_ROOT,
    R_RUNNER,
    RUST_BUNDLE,
    SERVICE_DIR,
    SERVICE_SOURCE,
    TEMPLATES,
    UV_VERSION,
    WORKER_PYTHONS_DIR,
    Capture,
    ExportError,
    _bundle_name,
    _image_python,
    _rust_folder,
)
from .blocks import r_system_packages
from .connectors import IBM_MQ_CLIENT_SHA256, IBM_MQ_CLIENT_URL
from .pipelines import describe_trigger
from .variables import dockerfile_variables

# Deployment files, rendered with the service's name: (template, destination).
# The arm64 entry of the image workflow's matrix, left out when the image is amd64 only.
ARM64_MATRIX_ENTRY = """          - platform: linux/arm64
            arch: arm64
            runner: arm
"""
DEPLOY_FILES = (
    ('tekton/pipeline.yaml', '.tekton/pipeline.yaml'),
    ('tekton/tasks.yaml', '.tekton/tasks.yaml'),
    ('tekton/listener.yaml', '.tekton/listener.yaml'),
    ('deploy/ibm/code-engine.sh', 'deploy/ibm/code-engine.sh'),
    ('deploy/ibm/README.md', 'deploy/ibm/README.md'),
    ('deploy/kubernetes.yaml', 'deploy/kubernetes.yaml'),
    ('ci/github-build-image.yml', '.github/workflows/build-image.yml'),
)


def _environment_comment(capture_: Capture) -> str:
    """
    The variables the container needs, as comment lines for the deploy files. The template's
    line is #$environment, so the template is valid YAML before it is filled in.
    """
    lines = []
    for variable in capture_.manifest.get('environment') or []:
        flags = [f for f, on in (('required', variable['required']),
                                 ('secret', variable['secret'])) if on]
        lines.append(f"   {variable['name']}{f'  ({", ".join(flags)})' if flags else ''}")
    return '\n#'.join(lines) or '   none: the blocks read no environment variable.'


def _write_deploy_files(capture_: Capture, out_dir: Path) -> None:
    environment = _environment_comment(capture_)
    for template, destination in DEPLOY_FILES:
        text = string.Template((TEMPLATES / template).read_text(encoding='utf-8')).safe_substitute(
            environment=environment,
            name=capture_.name,
            project=capture_.project.name,
        )
        if template == 'ci/github-build-image.yml' and capture_.amd64_only:
            if ARM64_MATRIX_ENTRY not in text:
                raise ExportError([f'{template} has no arm64 entry to leave out.'])
            text = text.replace(ARM64_MATRIX_ENTRY, '')
        target = out_dir / destination
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding='utf-8')
        if target.suffix == '.sh':
            target.chmod(0o755)


def _copy_mage_python(target: Path) -> None:
    # Excluded folders are pruned, not walked: in a source checkout they hold the Rust target
    # and the frontend, half a million files.
    excluded = {p.as_posix() for p in MAGE_EXCLUDED_PATHS}
    for folder, directories, files in os.walk(MAGE_ROOT):
        relative_folder = Path(folder).relative_to(MAGE_ROOT)
        directories[:] = [
            d for d in directories
            if d not in MAGE_EXCLUDED_DIRS and (relative_folder / d).as_posix() not in excluded
        ]
        r_runner = relative_folder.is_relative_to(R_RUNNER)
        for name in files:
            if not r_runner and not name.endswith(MAGE_DATA_SUFFIXES):
                continue
            destination = target / relative_folder / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(Path(folder) / name, destination)


def _copy_mage_integrations(target: Path) -> None:
    """The mage_integrations package, for data integration connectors that run as their
    Python programs (singer_runtime: python): its sources, destinations and their data files
    (stream schemas), without tests."""
    import importlib.util

    # Through a module inside it: from a source checkout's root, `mage_integrations` is the
    # outer folder (a namespace package), not the package.
    root = Path(importlib.util.find_spec('mage_integrations.sources').origin).resolve().parents[1]
    for folder, directories, files in os.walk(root):
        directories[:] = [d for d in directories if d not in ('tests', '__pycache__')]
        relative_folder = Path(folder).relative_to(root)
        for name in files:
            if name.endswith(('.pyc', '.pyo')):
                continue
            destination = target / relative_folder / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(Path(folder) / name, destination)


def _copy_tree(source: Path, target: Path, skip: Iterable[str]) -> None:
    skip = set(skip)

    def ignore(directory, names):
        return [n for n in names if n in skip]

    shutil.copytree(source, target, ignore=ignore, dirs_exist_ok=True)


def _rust_environments_used(capture_: Capture) -> List[Optional[str]]:
    """The Rust environments of the exported crates: None (the default) first."""
    used = {capture_.rust_environments.get(crate) for _, crate in capture_.rust_blocks}
    return sorted(used, key=lambda e: (e is not None, e or ''))


def _copy_rust_workspace(capture_: Capture, target: Path,
                         environment: Optional[str] = None) -> bool:
    """Copies an environment's workspace with its blocks and bundle; returns whether its
    Cargo.lock lets the image build with --locked."""
    from mage_ai.data_preparation.models.block.rust import workspace as ws

    root = ws.workspace_root(str(capture_.project), environment)
    target.mkdir(parents=True, exist_ok=True)
    for name in ('Cargo.toml', 'Cargo.lock', 'rust-toolchain.toml'):
        if (root / name).is_file():
            shutil.copy2(root / name, target / name)
    _copy_tree(root / '.mage' / 'sdk', target / '.mage' / 'sdk', ['target'])
    crates = list(dict.fromkeys(
        crate for _, crate in capture_.rust_blocks
        if capture_.rust_environments.get(crate) == environment
    ))
    for crate in crates:
        _copy_tree(root / '.mage' / 'blocks' / crate, target / '.mage' / 'blocks' / crate,
                   ['target'])
        _block_library(target / '.mage' / 'blocks' / crate)
    _write_bundle(target, [c for c in crates if c not in capture_.rust_stream_crates],
                  [c for c in crates if c in capture_.rust_stream_crates],
                  name=_bundle_name(environment))
    return _sync_cargo_lock(capture_, target)


def _block_library(directory: Path) -> None:
    """
    Turns a block's crate into a library whose mage_run runs the block, for the bundle.
    The block's code stays the crate's root, as in Mage, so its items and imports mean
    the same; only the generated main becomes a public function.
    """
    from mage_ai.data_preparation.models.block.rust import source as block_source

    src = directory / 'src'
    main = (src / 'main.rs').read_text(encoding='utf-8')
    generated = (src / block_source.MAIN_FILE).read_text(encoding='utf-8')
    call = re.search(r'fn main\(\) \{\s*mage::main\((.*)\);\s*\}\s*$', generated, re.S)
    stream = re.search(
        r'fn main\(\) \{\s*mage::serve_stream\(vec!\[\("block", '
        r'\|\| (mage::stream_block\(.*\))\)\]\);\s*\}\s*$',
        generated, re.S,
    )
    if call is not None:
        arguments = call.group(1)
        (src / 'mage_lib.rs').write_text(
            f'{block_source.GENERATED_MARKER}\n'
            f'pub fn mage_run() -> ! {{\n    mage::main({arguments});\n}}\n\n'
            '/// The block for a chain of blocks run in one process (mage::run_chain).\n'
            f'pub fn mage_block() -> mage::ChainBlock {{\n    mage::chain_block({arguments})\n}}\n',
            encoding='utf-8',
        )
    elif stream is not None:
        (src / 'mage_lib.rs').write_text(
            f'{block_source.GENERATED_MARKER}\n'
            '/// The stream block, for the program that serves a stream (mage::serve_stream).\n'
            f'pub fn mage_stream_block() -> mage::StreamBlock {{\n    {stream.group(1)}\n}}\n',
            encoding='utf-8',
        )
    else:
        raise ExportError([f'{directory.name}: its generated main is not the expected one.'])
    (src / 'lib.rs').write_text(
        main.replace(f'include!("{block_source.MAIN_FILE}");', 'include!("mage_lib.rs");'),
        encoding='utf-8',
    )
    (src / 'main.rs').unlink()
    (src / block_source.MAIN_FILE).unlink()
    manifest = directory / 'Cargo.toml'
    text = manifest.read_text(encoding='utf-8')
    binary = re.compile(r'\[\[bin\]\]\nname = "[^"]+"\npath = "src/main.rs"\n')
    if not binary.search(text):
        raise ExportError([f'{directory.name}: its Cargo.toml has no block binary to replace.'])
    manifest.write_text(binary.sub('[lib]\npath = "src/lib.rs"\n', text, count=1), encoding='utf-8')


def _write_bundle(workspace: Path, crates: List[str], stream_crates: List[str] = (),
                  name: str = RUST_BUNDLE) -> None:
    """
    One binary for all the Rust blocks: each block's binary held a copy of Polars (about
    75 MB), and after a few minutes idle macOS and Linux load each from disk again. Stream
    transformers (`stream_crates`) run in it with MAGE_STREAM=1, as one resident program.
    """
    bundle = workspace / '.mage' / 'bundle'
    (bundle / 'src').mkdir(parents=True, exist_ok=True)
    dependencies = 'mage-block = { workspace = true }\n' + ''.join(
        f'{crate} = {{ path = "../blocks/{crate}" }}\n' for crate in [*crates, *stream_crates]
    )
    (bundle / 'Cargo.toml').write_text(
        '# Generated by mage export service: the Rust blocks of the service in one binary.\n'
        f'[package]\nname = "{name}"\nversion = "0.0.0"\nedition = "2024"\n'
        f'publish = false\n\n[[bin]]\nname = "{name}"\npath = "src/main.rs"\n\n'
        f'[dependencies]\n{dependencies}', encoding='utf-8'
    )
    arms = ''.join(f'        "{crate}" => {crate}::mage_run(),\n' for crate in crates)
    entries = ''.join(f'            ("{crate}", {crate}::mage_block),\n' for crate in crates)
    streams = ''.join(
        f'            ("{crate}", {crate}::mage_stream_block),\n' for crate in stream_crates
    )
    (bundle / 'src' / 'main.rs').write_text(
        '// Generated by mage export service. MAGE_BLOCK names the block, MAGE_CHAIN=1 runs\n'
        '// the chain of blocks job.json lists in this process, MAGE_STREAM=1 serves the\n'
        '// stream blocks stream.json lists, and MAGE_RESIDENT=1 serves the jobs of many runs\n'
        '// read from stdin; the job directory is the first argument, as for a block\'s own\n'
        '// binary.\n'
        'fn main() {\n'
        '    if std::env::var("MAGE_RESIDENT").is_ok_and(|v| v == "1") {\n'
        '        mage::serve_jobs(vec![\n'
        f'{entries}'
        '        ]);\n'
        '    }\n'
        '    if std::env::var("MAGE_STREAM").is_ok_and(|v| v == "1") {\n'
        '        mage::serve_stream(vec![\n'
        f'{streams}'
        '        ]);\n'
        '    }\n'
        '    if std::env::var("MAGE_CHAIN").is_ok_and(|v| v == "1") {\n'
        '        mage::run_chain(vec![\n'
        f'{entries}'
        '        ]);\n'
        '    }\n'
        '    let block = std::env::var("MAGE_BLOCK").unwrap_or_default();\n'
        '    match block.as_str() {\n'
        f'{arms}'
        '        other => {\n'
        '            eprintln!("This service has no Rust block {other:?} (MAGE_BLOCK).");\n'
        '            std::process::exit(2);\n'
        '        }\n'
        '    }\n'
        '}\n', encoding='utf-8'
    )
    manifest = workspace / 'Cargo.toml'
    text = manifest.read_text(encoding='utf-8')
    members = re.search(r'members\s*=\s*\[([^\]]*)\]', text)
    if members is None:
        raise ExportError([f'{manifest} has no workspace members.'])
    if '.mage/bundle' not in members.group(1):
        listed = members.group(1).rstrip().rstrip(',')
        text = (text[:members.start(1)] + f'{listed}, ".mage/bundle"' + text[members.end(1):])
        manifest.write_text(text, encoding='utf-8')


def _sync_cargo_lock(capture_: Capture, workspace: Path) -> bool:
    """
    Brings the copied Cargo.lock in line with the exported crates: Mage builds blocks
    without --locked, so a project's lock can lag behind its Cargo.toml, and the export
    leaves out the crates of other pipelines. Locked versions are kept. Returns whether
    the image can build with --locked.
    """
    from mage_ai.data_preparation.models.block.rust.build import RustBuildError, _cargo

    lock = workspace / 'Cargo.lock'
    before = lock.read_bytes() if lock.is_file() else None
    try:
        cargo = _cargo()
    except RustBuildError:
        capture_.notes.append(
            'Cargo is not installed here, so Cargo.lock was not checked; the image resolves '
            'crate versions when it builds.'
        )
        return False
    error = ''
    for offline in (['--offline'], []):
        try:
            result = subprocess.run(
                [cargo, 'metadata', '--format-version', '1', *offline],
                capture_output=True, cwd=workspace, text=True, timeout=600,
            )
        except subprocess.TimeoutExpired:
            error = 'cargo metadata timed out'
            continue
        if result.returncode == 0:
            break
        error = (result.stderr.strip().splitlines() or ['cargo metadata failed'])[-1]
    else:
        capture_.notes.append(
            f'Cargo.lock could not be updated ({error}); the image resolves crate versions '
            'when it builds.'
        )
        return False
    if before is not None and lock.read_bytes() != before:
        capture_.notes.append(
            'Cargo.lock was updated for the exported crates; locked versions were kept.'
        )
    return lock.is_file()


def _copy_service_source(target: Path) -> None:
    if not (SERVICE_SOURCE / 'Cargo.toml').is_file():
        raise ExportError([
            f'The pipeline service source is missing from {SERVICE_SOURCE}; this Mage '
            'installation cannot export services.'
        ])
    _copy_tree(SERVICE_SOURCE, target, ['target', '.git'])


def _rust_version() -> str:
    toolchain = SERVICE_SOURCE / 'rust-toolchain.toml'
    if not toolchain.exists():
        return '1.98.0'
    match = re.search(r'channel\s*=\s*"([^"]+)"', toolchain.read_text(encoding='utf-8'))
    return match.group(1) if match else '1.98.0'


RV_VERSION = '0.20.0'
# The key CRAN's Debian page names for its repositories (Johannes Ranke's, new on
# 2026-11-19; the old one no longer verifies them).
CRAN_KEY_URL = (
    'https://keyserver.ubuntu.com/pks/lookup?op=get'
    '&search=0xBA4EE5DE858FFFA7CFD8563908FC7B745769E9E4'
)
RV_URL = (
    'https://github.com/A2-ai/rv/releases/download/v${RV_VERSION}/'
    'rv-v${RV_VERSION}-$(uname -m)-unknown-linux-gnu.tar.gz'
)
# Loads Mage's R runner without Mage's Block (as the worker does) and installs mageml.
R_PREPARE = (
    "import importlib, importlib.util, os, sys, types; "
    "d = os.path.join(os.path.dirname(importlib.util.find_spec('mage_ai').origin), "
    "'data_preparation', 'models', 'block', 'r'); "
    "p = types.ModuleType('mage_service_r'); p.__path__ = [d]; sys.modules['mage_service_r'] = p; "
    "rt = importlib.import_module('mage_service_r.runtime'); "
    "print(rt.prepare(rt.r_config()))"
)


def _r_environment_steps(capture_: Capture) -> str:
    """The Dockerfile steps that install each R environment's packages as its rv.lock pins
    them: the default in /srv/mage-service/r, named ones where block_environments finds them
    in the project (ADR-0040)."""
    steps = []
    if capture_.r_project is not None:
        steps.append(
            'ENV MAGE_R_PROJECT_DIR=/srv/mage-service/r\n'
            "# The R packages of the project's R environment, as rv.lock pins them.\n"
            'COPY r /srv/mage-service/r\n'
            'RUN --mount=type=cache,target=/root/.cache/rv cd /srv/mage-service/r && rv sync\n'
        )
    project = capture_.project.name
    for name in sorted(capture_.r_environments):
        target = f'/srv/mage-service/{project}/r_environments/{name}'
        steps.append(
            f'# The packages of R environment {name}, as its rv.lock pins them.\n'
            f'COPY r_environments/{name} {target}\n'
            f'RUN --mount=type=cache,target=/root/.cache/rv cd {target} && rv sync\n'
        )
    return ''.join(steps)


def _r_prepare(capture_: Capture) -> str:
    """Installs mageml and checks each R environment the blocks use, at build time."""
    if not capture_.r_environments:
        return R_PREPARE
    environments = ([None] if capture_.r_project is not None else []) + sorted(
        capture_.r_environments)
    project = f'/srv/mage-service/{capture_.project.name}'
    return R_PREPARE.replace(
        "print(rt.prepare(rt.r_config()))",
        f"[print(rt.prepare(rt.r_config('{project}', e))) for e in {environments!r}]",
    )


def _uses_sdk_feature(capture_: Capture, feature: str) -> bool:
    """
    Whether the Cargo.toml of a Rust environment the blocks use, or the crate of a Rust
    block whose code uses the feature's module, turns on a feature of MageML's crate.
    """
    import tomllib

    from mage_ai.data_preparation.models.block.rust import workspace as ws

    manifests = []
    for environment in [None, *sorted(set(capture_.rust_environments.values()))]:
        rust = ws.workspace_root(str(capture_.project), environment)
        manifests += [rust / 'Cargo.toml',
                      *sorted((rust / '.mage' / 'blocks').glob('*/Cargo.toml'))]
    for path in manifests:
        try:
            manifest = tomllib.loads(path.read_text(encoding='utf-8'))
        except (OSError, tomllib.TOMLDecodeError):
            continue
        dependencies = (manifest.get('workspace') or {}).get('dependencies') or \
            manifest.get('dependencies') or {}
        block = dependencies.get('mage-block')
        if isinstance(block, dict) and feature in (block.get('features') or []):
            return True
    return False


def _worker_installs(capture_: Capture, uv_version: str) -> str:
    """The image's extra Python workers: each a virtual environment built from its uv.lock,
    on the image's Python or, for a worker on another one, on that Python from uv."""
    steps = []
    image_python = _image_python(capture_)
    entries = [(alias, worker.python, None) for alias, worker in capture_.extra_workers.items()]
    entries += [(name, merged['python'], merged['members'])
                for name, merged in capture_.merged_workers.items()]
    for alias, python, members in sorted(entries, key=lambda e: e[0]):
        if python == image_python:
            venv = ('    UV_PYTHON_DOWNLOADS=never uv venv .venv --python /usr/local/bin/python3 '
                    '&& \\\n')
        else:
            # From python-build-standalone, or UV_PYTHON_INSTALL_MIRROR in the uv-env
            # secret for a build without the internet.
            venv = (f'    export UV_PYTHON_INSTALL_DIR={WORKER_PYTHONS_DIR} && \\\n'
                    f'    uv python install {python} && \\\n'
                    f'    UV_PYTHON_DOWNLOADS=never uv venv .venv --python {python} '
                    '&& \\\n')
        if members:
            title = (f'# Python workers {", ".join(members)}: the same package versions, one '
                     'environment, from their resolved versions.\n')
            install = ('    uv pip sync --python .venv/bin/python --no-cache --compile-bytecode '
                       'requirements.txt && \\\n')
        else:
            title = f'# Python worker {alias}: the blocks that select it run in this environment.\n'
            install = ('    uv sync --locked --no-dev --no-install-project --no-cache \\\n'
                       '      --compile-bytecode && \\\n')
        steps.append(
            title
            + f'COPY workers/{alias}/ {SERVICE_DIR}/workers/{alias}/\n'
            'RUN --mount=type=secret,id=uv-env,required=false \\\n'
            f'    pip install uv=={uv_version} && \\\n'
            f'    cd {SERVICE_DIR}/workers/{alias} && \\\n'
            '    if [ -f /run/secrets/uv-env ]; then \\\n'
            '      set -a; . /run/secrets/uv-env; set +a; fi && \\\n'
            f'{venv}'
            + install
            + '    pip uninstall -y uv\n'
        )
    return ''.join(steps)


def _dockerfile(capture_: Capture) -> str:
    project = capture_.project.name
    uv_version = capture_.uv_version or UV_VERSION
    rust = _rust_version()
    python_version = f'{sys.version_info.major}.{sys.version_info.minor}'
    if capture_.environment is not None:
        python_version = capture_.environment.python
    # ONNX Runtime's static library needs GCC 14's C++ library, which Debian has from trixie
    # on: the Rust programs build on trixie and run on it.
    onnx = _uses_sdk_feature(capture_, 'onnx')
    build_base = 'trixie' if onnx else 'bookworm'
    rust_blocks = ''
    copy_blocks = ''
    if capture_.rust_blocks:
        locked = '--locked ' if capture_.rust_locked else ''
        # ONNX Runtime is C++: linking it needs the C++ standard library of g++.
        cxx = (
            'RUN apt-get update && apt-get install -y --no-install-recommends g++ && \\\n'
            '    rm -rf /var/lib/apt/lists/*\n'
        ) if onnx else ''
        builds = []
        for environment in _rust_environments_used(capture_):
            folder = _rust_folder(environment)
            bundle = _bundle_name(environment)
            # Each service and environment has its own: the blocks crate has the same path
            # in every export.
            blocks_cache = f'{bundle}-{capture_.name}-{build_base}-$TARGETARCH'
            builds.append(
                f'COPY {folder} ./{folder}\n'
                'RUN --mount=type=cache,target=/usr/local/cargo/registry \\\n'
                f'    --mount=type=cache,id={blocks_cache},target=/build/{folder}/target \\\n'
                f'    cargo build --release {locked}--manifest-path {folder}/Cargo.toml '
                f'-p {bundle} && \\\n'
                f'    mkdir -p /out/bin && cp {folder}/target/release/{bundle} /out/bin/{bundle}\n'
            )
        what = 'one binary that runs any of them' if len(builds) == 1 \
            else 'one binary per Rust environment (ADR-0040)'
        rust_blocks = f'''
# The Rust blocks, compiled once here into {what}.
{cxx}{''.join(builds)}'''
        copy_blocks = 'COPY --from=build --chown=mage:mage /out/bin ./bin\n'
    r_install = ''
    r_prepare = ''
    if capture_.needs_r:
        folders = ([capture_.r_project] if capture_.r_project is not None else []) + [
            folder for _, folder in sorted(capture_.r_environments.items())
        ]
        names = list(dict.fromkeys(n for f in folders for n in r_system_packages(f)))
        system_packages = ''.join(f' \\\n      {name}' for name in names)
        # As in Mage's image: R 4.6 from CRAN's Debian repository and rv, which installs
        # the packages rv.lock pins (binaries where Posit has them, else from source).
        r_install = f'''
ARG RV_VERSION={RV_VERSION}
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && \\
    install -d /etc/apt/keyrings && curl -fsSL \\
      '{CRAN_KEY_URL}' \\
      -o /etc/apt/keyrings/cran_debian.asc && \\
    printf '%s\\n' 'Types: deb' 'URIs: https://cloud.r-project.org/bin/linux/debian/' \\
      'Suites: trixie-cran46/' 'Components:' \\
      'Signed-By: /etc/apt/keyrings/cran_debian.asc' \\
      > /etc/apt/sources.list.d/cran.sources && \\
    apt-get update && \\
    apt-get install -y --no-install-recommends r-base-core r-recommended r-base-dev \\
      cmake libcurl4-openssl-dev libfontconfig1-dev libfreetype6-dev libfribidi-dev \\
      libharfbuzz-dev libicu-dev libjpeg-dev libmariadb-dev libpng-dev libpq-dev \\
      libssl-dev libtiff-dev libuv1-dev libwebp-dev libxml2-dev make xz-utils \\
      zlib1g-dev{system_packages} && \\
    curl -fsSL "{RV_URL}" \\
      | tar -xz -C /usr/local/bin rv && \\
    rm -rf /var/lib/apt/lists/*
ENV LIBARROW_MINIMAL=false \\
    MAGE_R_CACHE_DIR=/srv/mage-service/r-cache \\
    MAGE_R_SYNC=check
{_r_environment_steps(capture_)}'''
        # Mage's mageml package, installed now: the image's files are read-only at run time.
        prepare = _r_prepare(capture_)
        r_prepare = f'''RUN PYTHONPATH=/srv/mage-service/python python3 -c "{prepare}" && \\
    chown -R mage:mage /srv/mage-service/r-cache
# The R library was synced and checked above; nothing changes it at run time. rv still
# reads its cache directory, which must be writable: /tmp is, also on Kubernetes.
ENV MAGE_R_SYNC=off \\
    XDG_CACHE_HOME=/tmp/mage-service-cache
'''
    if capture_.needs_python:
        base = 'trixie' if capture_.needs_r or onnx else 'bookworm'
        db2_guard = ''
        if capture_.needs_db2_client:
            db2_guard = (
                '# IBM builds its Db2 client (ibm_db) for linux/amd64 only.\n'
                'ARG TARGETARCH\n'
                'RUN if [ "$TARGETARCH" != "amd64" ]; then \\\n'
                '      echo "IBM\'s Db2 client is for linux/amd64 only; build with --platform '
                'linux/amd64" >&2; \\\n'
                '      exit 1; fi\n'
            )
        runtime = f'''FROM python:{python_version}-slim-{base}
ENV PYTHONDONTWRITEBYTECODE=1 \\
    PYTHONUNBUFFERED=1 \\
    PIP_NO_CACHE_DIR=1 \\
    PIP_DISABLE_PIP_VERSION_CHECK=1
{db2_guard}# The packages of uv.lock, each checked against its hash, into the image's Python. A
# private index's credentials come in as a build secret, a file of UV_INDEX_* lines that
# no layer keeps: docker build --secret id=uv-env,src=uv.env .
COPY pyproject.toml uv.lock /tmp/service-python/
RUN --mount=type=secret,id=uv-env,required=false \\
    pip install uv=={uv_version} && \\
    cd /tmp/service-python && \\
    if [ -f /run/secrets/uv-env ]; then set -a; . /run/secrets/uv-env; set +a; fi && \\
    UV_PROJECT_ENVIRONMENT=/usr/local uv sync --locked --no-dev --no-install-project \\
      --no-cache --compile-bytecode && \\
    pip uninstall -y uv && rm -rf /tmp/service-python
{_worker_installs(capture_, uv_version)}{r_install}'''
        python_env = (
            ' \\\n    PYTHONPATH=/srv/mage-service/python'
            ' \\\n    MAGE_SERVICE_PYTHON=python3'
        )
        copy_python = 'COPY --chown=mage:mage python ./python\n'
    else:
        runtime = f'FROM debian:{build_base}-slim\n'
        python_env = ''
        copy_python = ''
    # jemalloc: about 30% less memory than the system allocator at the same throughput; its
    # build needs make, which the Kafka step installs too.
    engine_features = ' --features ' + ','.join(
        f'mage-service/{feature}' for feature in [*capture_.engine_features, 'jemalloc']
    )
    kafka_build = ''
    if capture_.needs_kafka:
        # librdkafka builds with CMake, OpenSSL from source (make, perl), and includes curl's
        # header (I-40). All of it links statically: the runtime image needs nothing more.
        kafka_build = (
            '# The Kafka connector builds librdkafka and OpenSSL from source.\n'
            'RUN apt-get update && apt-get install -y --no-install-recommends cmake g++ make \\\n'
            '      perl libcurl4-openssl-dev && \\\n'
            '    rm -rf /var/lib/apt/lists/*\n'
        )
    else:
        kafka_build = (
            '# jemalloc, the engine\'s allocator, builds with make.\n'
            'RUN apt-get update && apt-get install -y --no-install-recommends make && \\\n'
            '    rm -rf /var/lib/apt/lists/*\n'
        )
    ibm_mq_stage = ''
    copy_ibm_mq = ''
    ibm_mq_env = ''
    if capture_.needs_ibm_mq:
        ibm_mq_stage = f'''
# IBM's redistributable MQ client, for the IBM MQ connector, which loads it at run time. IBM
# publishes it for linux/amd64 only: build with --platform linux/amd64.
FROM debian:{build_base}-slim AS ibm-mq
ARG TARGETARCH
RUN if [ "$TARGETARCH" != "amd64" ]; then \\
      echo "IBM MQ's client is for linux/amd64 only; build with --platform linux/amd64" >&2; \\
      exit 1; fi && \\
    apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && \\
    curl -fsSL --retry 5 --retry-all-errors --retry-delay 10 \\
      -o /tmp/mq.tar.gz {IBM_MQ_CLIENT_URL} && \\
    echo "{IBM_MQ_CLIENT_SHA256}  /tmp/mq.tar.gz" | sha256sum -c - && \\
    mkdir -p /opt/mqm && tar -xzf /tmp/mq.tar.gz -C /opt/mqm && \\
    cd /opt/mqm && rm -rf bin inc java lap lib samp swidtag && \\
    find msg -mindepth 1 -maxdepth 1 ! -name en_US -exec rm -rf {{}} + && \\
    rm -f lib64/*.a lib64/*.dll lib64/libimq*
'''
        copy_ibm_mq = 'COPY --from=ibm-mq /opt/mqm /opt/mqm\n'
        # The client writes its error logs under its data path; the root file system may be
        # read-only, /tmp is writable.
        ibm_mq_env = (
            ' \\\n    MAGE_SERVICE_MQ_LIBRARY=/opt/mqm/lib64/libmqm_r.so'
            ' \\\n    LD_LIBRARY_PATH=/opt/mqm/lib64'
            ' \\\n    MQ_OVERRIDE_DATA_PATH=/tmp/mage-mq'
        )
    # The project's LLM gateway settings (llm_settings.py), which the engine serves.
    copy_llm = ('COPY --chown=mage:mage llm.json ./llm.json\n'
                if (capture_.project / 'llm.yaml').is_file() else '')
    project_env = dockerfile_variables(capture_)
    if capture_.models:
        copy_models = 'COPY --chown=mage:mage models ./models\n'
        models_env = ' \\\n    MAGE_SERVICE_MODELS_DIR=/srv/mage-service/models'
    else:
        copy_models = ''
        models_env = ''
    return f'''# syntax=docker/dockerfile:1.7
# {capture_.name}: pipelines exported from the Mage project {project}.
# docker build -t {capture_.name} .

FROM rust:{rust}-slim-{build_base} AS build
# Cargo's target folder is cached for each Debian release and CPU: a binary from another
# release can need a newer glibc, and the amd64 and arm64 builds run at the same time.
ARG TARGETARCH
WORKDIR /build
{kafka_build}COPY build/mage_service ./mage_service
RUN --mount=type=cache,target=/usr/local/cargo/registry \\
    --mount=type=cache,id=mage-service-{build_base}-$TARGETARCH,target=/build/mage_service/target \\
    cargo build --release --locked --manifest-path mage_service/Cargo.toml \\
      -p mage-service -p mage-console{engine_features} && \\
    mkdir -p /out && \\
    cp mage_service/target/release/mage-service mage_service/target/release/mage-console /out/
{rust_blocks}{ibm_mq_stage}
{runtime}RUN groupadd --system --gid 10001 mage && \\
    useradd --system --uid 10001 --gid mage --home-dir /srv/mage-service --no-create-home mage && \\
    mkdir -p /srv/mage-service /var/lib/mage-service && \\
    chown mage:mage /var/lib/mage-service
WORKDIR /srv/mage-service
COPY --from=build /out/mage-service /out/mage-console /usr/local/bin/
{copy_ibm_mq}{copy_python}{copy_blocks}{copy_models}COPY --chown=mage:mage {project} ./{project}
COPY --chown=mage:mage service.json ./service.json
{copy_llm}{r_prepare}
ENV MAGE_SERVICE_DIR=/srv/mage-service \\
    MAGE_SERVICE_DATA=/var/lib/mage-service \\
    MAGE_SERVICE_HOST=0.0.0.0 \\
    MAGE_SERVICE_PORT=8080{models_env}{python_env}{ibm_mq_env}
{project_env}USER mage
VOLUME /var/lib/mage-service
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=3 \\
    CMD ["mage-service", "health"]
RUN mage-service validate
ENTRYPOINT ["mage-service"]
CMD ["serve"]
'''


def _compose(capture_: Capture) -> str:
    return f'''# docker compose up --build
services:
  {capture_.name}:
    build: .
    # IMAGE=registry/name:tag docker compose up -d runs a built version; see the README.
    image: ${{IMAGE:-{capture_.name}:latest}}
    ports:
      - "127.0.0.1:${{PORT:-8080}}:8080"
    environment:
      # Every API call needs this token. compose stops when it is not set (in .env or the
      # shell): a default would be a token everyone knows.
      MAGE_SERVICE_TOKEN: ${{MAGE_SERVICE_TOKEN:?Set MAGE_SERVICE_TOKEN in .env or the shell}}
      # on: this service runs the active time triggers. Keep it off while Mage runs them.
      MAGE_SERVICE_SCHEDULES: ${{MAGE_SERVICE_SCHEDULES:-off}}
    env_file:
      - path: .env
        required: false
    volumes:
      - data:/var/lib/mage-service
    read_only: true
    tmpfs:
      - /tmp
    stop_grace_period: 75s
    restart: unless-stopped
volumes:
  data:
'''


def _readme(capture_: Capture) -> str:
    pipelines = capture_.manifest['pipelines']
    first = pipelines[0]['uuid']
    rows = '\n'.join(
        f"| `{p['uuid']}` | {len(p['blocks'])} | "
        + (', '.join(
            f"{t['name']} ({describe_trigger(t)}{'' if t['active'] else ', inactive'})"
            for t in p['triggers']
        ) or 'API only')
        + ' |'
        for p in pipelines
    )
    variables = capture_.manifest.get('environment') or []
    if variables:
        header = '| Variable | Required | Secret | Read in |\n| --- | --- | --- | --- |\n'
        environment = header + '\n'.join(
            f"| `{v['name']}` | {'yes' if v['required'] else 'no'} | "
            f"{'yes' if v['secret'] else 'no'} | {', '.join(v['used_by'])} |"
            for v in variables
        )
    else:
        environment = 'The exported code reads no environment variables.'
    models = capture_.manifest.get('models') or []
    if models:
        models_text = '| Model | MLflow URI | Version | Flavors |\n| --- | --- | --- | --- |\n' + \
            '\n'.join(
                f"| `{m['name']}` | `{m['uri']}` | {m.get('version') or '-'} | "
                f"{', '.join(m.get('flavors') or []) or '-'} |"
                for m in models
            )
    else:
        models_text = 'This service embeds no models.'
    template = string.Template((TEMPLATES / 'README.md').read_text(encoding='utf-8'))
    return template.safe_substitute(
        environment=environment,
        models=models_text,
        name=capture_.name,
        project=capture_.project.name,
        exported_at=capture_.manifest['service']['exported_at'],
        rows=rows,
        first=first,
        platforms=','.join(capture_.platforms),
    )


def _env_example(capture_: Capture) -> str:
    lines = [
        '# Copy to .env and fill in; never commit .env. compose.yaml and `docker run',
        '# --env-file .env` read it.',
        'MAGE_SERVICE_TOKEN=',
    ]
    for variable in capture_.manifest.get('environment') or []:
        notes = []
        if variable['required']:
            notes.append('required')
        if variable['secret']:
            notes.append('secret')
        notes.append('read in ' + ', '.join(variable['used_by']))
        lines.append(f"# {'; '.join(notes)}")
        lines.append(f"{variable['name']}=")
    return '\n'.join(lines) + '\n'
