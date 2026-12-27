"""
Reading a project into a Capture: pipelines, blocks, environments and models, with every
unsupported setting reported.
"""
import hashlib
import json
import os
import re
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .artifacts import _include_artifacts, _include_shared_code
from .base import (
    EXCLUDED_DISTRIBUTIONS,
    SCHEMA_VERSION,
    Capture,
    ExportError,
    _digest,
    _image_python,
    _mage_version,
    export_time,
    service_name,
)
from .blocks import _r_project
from .pipelines import _pipeline_entry
from .requirements import _requirements
from .settings import _environment
from .variables import capture_variables


def capture(
    project: str,
    pipeline_uuids: List[str],
    name: Optional[str] = None,
    max_concurrent_runs: Optional[int] = None,
    models: Optional[List[str]] = None,
    includes: Optional[List[str]] = None,
    challengers: Optional[Dict[str, Dict]] = None,
    audits: Optional[Dict[str, Dict]] = None,
    alerts: Optional[Dict] = None,
    variables: Optional[Dict] = None,
    local: bool = False,
) -> Capture:
    """Reads the pipelines and everything they need; raises ExportError with every problem.
    `variables`, a run's, are read over each pipeline's own by the blocks' settings
    ({{ variables('name') }}). `local`: the build runs on this machine (Capture.local)."""
    from mage_ai.settings.repo import set_repo_path

    project_path = Path(project).resolve()
    if not (project_path / 'metadata.yaml').exists() and not (project_path / 'pipelines').is_dir():
        raise ExportError([
            f'{project_path} is not a Mage project: it has no metadata.yaml or pipelines folder.'
        ])
    set_repo_path(str(project_path))
    if str(project_path.parent) not in sys.path:
        sys.path.append(str(project_path.parent))

    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.data_preparation.repo_manager import get_repo_config

    problems: List[str] = []
    notes: List[str] = []
    service = service_name(name, pipeline_uuids)
    repo_config = get_repo_config(str(project_path))
    capture_ = Capture(name=service, project=project_path, manifest={}, notes=notes,
                       local=local)
    pipelines = []
    environments = {}
    for uuid in dict.fromkeys(pipeline_uuids):
        try:
            pipeline = Pipeline.get(uuid, repo_path=str(project_path), check_if_exists=True)
        except Exception as error:
            problems.append(f'Pipeline {uuid}: {error}')
            continue
        if pipeline is None:
            problems.append(f'Pipeline {uuid} does not exist in {project_path}.')
            continue
        if variables:
            pipeline.variables = {**(pipeline.variables or {}), **variables}
        entry = _pipeline_entry(pipeline, project_path, repo_config, capture_, problems,
                                max_concurrent_runs)
        if entry:
            pipelines.append(entry)
        environments[uuid] = _pipeline_environment(pipeline, problems, capture_)
        capture_variables(pipeline, capture_, problems)
    _check_after_runs(pipelines, notes, problems)
    for entry in pipelines:
        _check_integers(entry, problems)
    if problems:
        raise ExportError(problems)
    capture_.environment = _shared_environment(environments, problems)
    _check_extra_workers(capture_, problems)
    if problems:
        raise ExportError(problems)
    _merge_extra_workers(capture_)
    for entry in pipelines:
        for block in entry.get('blocks') or []:
            alias = capture_.block_workers.get((entry['uuid'], block['uuid']))
            if alias:
                block['python_worker'] = alias

    _include_shared_code(capture_, problems)
    _include_artifacts(capture_, includes or [], problems)
    for extra in ('io_config.yaml', 'requirements.txt', '__init__.py'):
        if (project_path / extra).is_file():
            capture_.files.add(project_path / extra)
    if problems:
        raise ExportError(problems)

    digest = hashlib.sha256()
    for path in sorted(capture_.files | capture_.stream_files):
        digest.update(str(path.relative_to(project_path)).encode())
        digest.update(_digest(path).encode())
    capture_.manifest = dict(
        schema_version=SCHEMA_VERSION,
        service=dict(
            name=service,
            project=project_path.name,
            exported_at=export_time(),
            mage_version=_mage_version(),
            source_sha256=digest.hexdigest(),
        ),
        pipelines=pipelines,
    )
    capture_.manifest['environment'] = _environment(capture_)
    if capture_.extra_workers or capture_.merged_workers:
        capture_.manifest['python_workers'] = {
            alias: f'workers/{alias}/.venv/bin/python'
            for alias in sorted([*capture_.extra_workers, *capture_.merged_workers])
        }
    if alerts:
        capture_.manifest['alerts'] = alerts
    if capture_.needs_default_r:
        capture_.r_project = _r_project(project_path)
    capture_.models = _models(capture_, models or [])
    capture_.challengers = dict(challengers or {})
    capture_.audits = dict(audits or {})
    missing = [m for m in capture_.challengers if m not in dict(capture_.models)]
    unaudited = [m for m in capture_.audits if m not in dict(capture_.models)]
    if missing or unaudited:
        raise ExportError(
            [f'Model {m} has challengers but the service embeds no model {m}.' for m in missing]
            + [f'Model {m} is audited but the service embeds no model {m}.' for m in unaudited]
        )
    if capture_.needs_python:
        capture_.requirements = _requirements(capture_)
        if capture_.environment is not None:
            _apply_environment(capture_)
    if capture_.amd64_only:
        notes.append(
            f'{" and ".join(capture_.amd64_only)}: IBM publishes it for linux/amd64 only, so '
            'the image builds for linux/amd64 only.'
        )
    return capture_


def _oversized(value, path: str):
    """(path, integer) for each integer that does not fit in 64 bits."""
    if isinstance(value, bool):
        return
    if isinstance(value, int) and not -2**63 <= value <= 2**64 - 1:
        yield path, value
    elif isinstance(value, dict):
        for key, item in value.items():
            yield from _oversized(item, f'{path}.{key}' if path else str(key))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _oversized(item, f'{path}[{index}]')


def _check_integers(entry: Dict, problems: List[str]) -> None:
    """
    The service holds variables as JSON numbers of 64 bits: a larger integer would lose
    digits, so it stops the export with the variable's name.
    """
    sources = [('variable', entry.get('variables') or {})]
    sources += [
        (f"trigger {t.get('name')} variable", t.get('variables') or {})
        for t in entry.get('triggers') or []
    ]
    for what, variables in sources:
        for path, value in _oversized(variables, ''):
            problems.append(
                f"Pipeline {entry['uuid']}, {what} {path}: {value} is too large for a 64-bit "
                'integer and the service would lose digits; write it as a string.'
            )


def _check_after_runs(entries: List[Dict], notes: List[str], problems: List[str]) -> None:
    """
    After-run triggers in the service: one that follows a pipeline left out of the service
    could never start, so it is left out with a note; a loop stops the export.
    """
    from mage_ai.orchestration.after_runs import trigger_problems

    exported = {e['uuid'] for e in entries}
    pairs = []
    for entry in entries:
        kept = []
        for trigger in entry['triggers']:
            if trigger['kind'] == 'after_run' and trigger['after_pipeline'] not in exported:
                notes.append(
                    f"Pipeline {entry['uuid']}, trigger {trigger['name']}: it follows "
                    f"{trigger['after_pipeline']}, which is not in the service; left out."
                )
                continue
            kept.append(trigger)
            if trigger['kind'] == 'after_run' and trigger['active']:
                pairs.append((entry['uuid'], dict(
                    after_pipeline=trigger['after_pipeline'],
                    after_status=trigger['after_status'],
                )))
        entry['triggers'] = kept
    for index, (uuid, settings) in enumerate(pairs):
        others = pairs[:index] + pairs[index + 1:]
        found = trigger_problems(uuid, settings, others)
        if found:
            problems.append(f'Pipeline {uuid}: {found[0]}')
            break


def _pipeline_environment(pipeline, problems: List[str], capture_: Capture = None):
    """
    The Python environment the pipeline's Python blocks run in: its Python worker when
    they all select the same one, or its requirements environment; None for Mage's. When
    its blocks select several workers, the blocks without one (or, when all have one, the
    worker most of them select) run in that environment, and each other worker becomes a
    virtual environment of its own in the image (capture_.extra_workers).
    """
    from mage_ai.data_preparation import environments

    try:
        selections = {}
        for block in pipeline.blocks_by_uuid.values():
            if str(getattr(block.language, 'value', block.language)) != 'python':
                continue
            if str(getattr(block.type, 'value', block.type)) not in \
                    environments.SUPPORTED_BLOCK_TYPES:
                continue
            selections[block.uuid] = environments.worker_selection(block)
        workers = {s for s in selections.values() if s not in (None, 'mage')}
        if not workers:
            return environments.pipeline_environment(pipeline)
        named, broken = environments._scan_workers(pipeline.repo_path)
        missing = sorted(alias for alias in workers if alias not in named)
        for alias in missing:
            problems.append(
                f'Pipeline {pipeline.uuid} selects Python worker "{alias}", which cannot be '
                f'used: {broken[alias]["reason"]}' if alias in broken else
                f'Pipeline {pipeline.uuid} selects Python worker "{alias}", which does not '
                'exist.')
        if missing:
            return None
        if len(set(selections.values())) == 1:
            [alias] = workers
            return named[alias]
        if capture_ is None:
            return None
        defaults = [uuid for uuid, selected in selections.items() if selected in (None, 'mage')]
        if defaults:
            primary_alias, primary = None, environments.pipeline_environment(pipeline)
        else:
            counts = Counter(selections.values())
            primary_alias = sorted(counts, key=lambda alias: (-counts[alias], alias))[0]
            primary = named[primary_alias]
        for uuid, alias in selections.items():
            if alias in (None, 'mage', primary_alias):
                continue
            capture_.block_workers[(pipeline.uuid, uuid)] = alias
            capture_.extra_workers[alias] = named[alias]
        return primary
    except environments.PipelineEnvironmentError as error:
        problems.append(str(error))
        return None


def _merge_extra_workers(capture_: Capture) -> None:
    """
    Builds the extra workers whose packages resolve to the same versions as one environment
    (environments.combine_check, state same): the image holds those packages once, and the
    service runs their blocks in one process, so a chain no longer stops between them. The
    versions are the same, so the blocks run as they would apart. A worker with
    combine = false, or a check uv could not make, stays apart.
    MAGE_EXPORT_MERGE_WORKERS=0 keeps every worker apart.
    """
    from mage_ai.data_preparation import environments

    if len(capture_.extra_workers) < 2 or \
            (os.getenv('MAGE_EXPORT_MERGE_WORKERS') or '1').lower() in ('0', 'false', 'off'):
        return
    repo_path = str(capture_.project)
    groups: List[List[str]] = []
    answers: Dict[Tuple[str, ...], Dict] = {}
    for alias in sorted(capture_.extra_workers):
        for group in groups:
            try:
                answer = environments.combine_check(repo_path, group + [alias])
            except environments.PipelineEnvironmentError:
                continue
            if answer.get('state') == 'same' and answer.get('resolved'):
                group.append(alias)
                answers[tuple(group)] = answer
                break
        else:
            groups.append([alias])
    for group in groups:
        if len(group) < 2:
            continue
        answer = answers[tuple(group)]
        name = '.'.join(group)
        capture_.merged_workers[name] = dict(
            members=group,
            python=capture_.extra_workers[group[0]].python,
            resolved=answer['resolved'],
        )
        for key, alias in list(capture_.block_workers.items()):
            if alias in group:
                capture_.block_workers[key] = name
        for alias in group:
            capture_.extra_workers.pop(alias)
        saved = answer.get('saved_bytes') or 0
        capture_.notes.append(
            f'Python workers {", ".join(group)} resolve to the same package versions: the '
            f'image builds one environment for them ({name})'
            + (f', {round(saved / 1e6)} MB less,' if saved >= 1e6 else ',')
            + ' and runs their blocks in one process.'
        )


def _check_extra_workers(capture_: Capture, problems: List[str]) -> None:
    """
    Each extra Python worker builds from its uv.lock: it needs a lock. A worker on another
    Python than the image's gets that Python from uv in the image (_worker_installs).
    """
    image_python = _image_python(capture_)
    for alias, worker in sorted(capture_.extra_workers.items()):
        if not (Path(worker.definition) / 'uv.lock').is_file():
            problems.append(
                f'Python worker {alias} has no uv.lock: run uv lock in '
                f'{worker.relative_definition()}; the image installs exactly what it locks.'
            )
        elif worker.python != image_python:
            capture_.notes.append(
                f'Python worker {alias} runs on Python {worker.python}, the image\'s Python '
                f'is {image_python}: the image installs Python {worker.python} with uv for it.'
            )


def _shared_environment(environments: Dict[str, Any], problems: List[str]):
    """
    The one environment the exported pipelines run in. A service image has one Python
    environment, so pipelines that declare different ones are exported separately.
    """
    declared = {uuid: env for uuid, env in environments.items() if env is not None}
    if not declared:
        return None
    if len(declared) < len(environments) or len(set(declared.values())) > 1:
        described = ', '.join(
            f'{uuid} ({kind})' for uuid, kind in (
                (uuid, 'its own environment' if env else "Mage's packages")
                for uuid, env in environments.items()
            )
        )
        problems.append(
            'The pipelines run in different Python environments and a service has one: '
            f'{described}. Export them as separate services.'
        )
        return None
    return next(iter(declared.values()))


def _apply_environment(capture_: Capture) -> None:
    """
    Pins the packages of the pipeline environment over the versions resolved from Mage's
    own: the blocks run with the environment's packages in Mage, so the service does too.
    The environment is built first when it does not exist yet.
    """
    from mage_ai.data_preparation import environments

    environment = capture_.environment
    try:
        environments.ensure(environment, log=lambda _line: None)
    except environments.PipelineEnvironmentError as error:
        raise ExportError([f'Building the pipeline environment failed: {error}'])
    marker = json.loads((environment.directory / environments.MARKER).read_text(encoding='utf-8'))
    for line in marker.get('packages') or []:
        match = re.match(r'\s*([A-Za-z0-9][A-Za-z0-9._-]*)==([^\s;]+)\s*$', line)
        if match is None:
            capture_.notes.append(
                f'The pipeline environment installs {line.strip()}, which is not a pinned '
                'release; add it to the project requirements.txt if the blocks need it.'
            )
            continue
        name = match.group(1).lower().replace('_', '-')
        if name not in EXCLUDED_DISTRIBUTIONS:
            capture_.requirements[name] = match.group(2)
    capture_.requirements = dict(sorted(capture_.requirements.items()))
    capture_.notes.append(
        f'The Python blocks run in the pipeline environment {environment.directory.name} '
        f'(Python {environment.python}); the image installs its packages.'
    )


def _models(capture_: Capture, options: List[str]) -> List[Tuple[str, str]]:
    """The models from --model, and those the code loads with literal names and uris."""
    from mage_ai.pipeline_services import model_export

    problems = []
    explicit: Dict[str, str] = {}
    for option in options:
        try:
            name, uri = model_export.parse_model_option(option)
        except ValueError as error:
            problems.append(str(error))
            continue
        explicit[name] = uri
    detected: Dict[str, str] = {}
    for path in sorted(capture_.files):
        if path.suffix != '.py':
            continue
        for name, uri in model_export.detect(path):
            where = path.relative_to(capture_.project)
            if name in explicit:
                continue
            if name in detected and detected[name] != uri:
                problems.append(
                    f'Model {name} is loaded with two uris, {detected[name]} and {uri} (in '
                    f'{where}); choose one with --model {name}=<uri>.'
                )
                continue
            if name not in detected:
                capture_.notes.append(f'Model {name} ({uri}) is loaded in {where}; it is embedded.')
            detected[name] = uri
    if problems:
        raise ExportError(problems)
    chosen = {**detected, **explicit}
    return sorted(chosen.items())
