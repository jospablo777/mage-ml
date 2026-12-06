"""
Services saved in the project, one folder each, tracked in Git with the pipelines:

    services/
      shop-live/
        service.yaml          # this module reads and writes it
        environments/dev.yaml # where and how it runs (see SERVICES_UX.md)
        service.lock          # written by `mage service build`

service.yaml:

    name: shop-live
    pipelines: [live_traffic, live_minute_kpis]
    engine: spark            # optional: one streaming pipeline on Spark Structured Streaming
                             # over Spark Connect (spark_stream.py); MageML's engine otherwise
    max_runs: 2              # optional: runs of each pipeline at once
    include: [models/churn.onnx]
    model_registry: http://mlflow:5000   # optional: where models are pulled from
    models:                  # optional: models embedded in the image
      - name: churn
        uri: models:/churn@champion
        challengers:         # optional: scored in the shadow, compared with the champion
          - name: v4
            uri: models:/churn/4
        shadow:
          sample: 0.25       # the share of inputs the challengers score (default 0.1)
        rollout:             # optional: a challenger answers a growing share of calls
          challenger: v4
          steps: [0.05, 0.25, 0.5, 1.0]   # shares of keyed rows, each held while gates pass
          hold: 15m
          min_rows: 500      # served rows a step needs before its gates count
          gates: {max_error_rate: 0.01, max_latency_ratio: 1.5, min_agreement: 0.9}
          promote: auto      # or manual: hold the last step (an A/B test)
        audit:               # optional: a record of every prediction
          features: values   # values, hash (one keyed hash of them) or none
          mask: [ssn]        # columns stored as ***
          hash: [email]      # columns stored as their keyed hash
          reasons: 3         # the top features behind each score (tree models)
    platforms: [linux/amd64] # where the image runs: linux/amd64, linux/arm64, or both
    alerts:                  # optional: where the service sends alerts
      on: [run_failed, run_late, stream_stopped, stream_lag, monitor_failed, model_rollout]
      channels:
        - kind: slack        # slack, teams, google_chat, discord, webhook or email
          url_env: SLACK_WEBHOOK_URL   # the variable holding the URL, never the URL
      cooldown_minutes: 10
      run_minutes: 60        # a run still running after this is late
      stream_lag: 100000     # messages behind above which a stream alerts

The Services page edits these files, and the `mage service` commands use them. Services in
the earlier single file, pipeline_services.yaml, are still read; saving one moves it to its
folder, and `mage service migrate` moves them all. Pipelines that start after another's runs
do it with their own after-run triggers, which MageML and the service both run.
"""
import os
import re
from pathlib import Path
from typing import Dict, List, Optional

import yaml

SERVICES_DIR = 'services'
SERVICE_FILE = 'service.yaml'
LOCK_FILE = 'service.lock'
ENVIRONMENTS_DIR = 'environments'
# The earlier single file, read for one more release.
LEGACY_FILE = 'pipeline_services.yaml'
FILE_NAME = LEGACY_FILE
HEADER = (
    '# Services exported from this project, edited by the Services page in MageML.\n'
    '# Export one with: mage export service <project> --service <name> --out <folder>\n'
)
SERVICE_HEADER = (
    '# A MageML service. Edit here or on the Services page; secrets never go in this folder.\n'
    '# mage service check|build|export <name>\n'
)
DEV_ENVIRONMENT = """# Where and how this service runs during development (mage service run).
# Values here are not secret; secrets are references, never values.
target: docker
schedules: off        # on runs the time triggers; keep off where MageML runs them
variables: {}
secrets: {}
"""
# Generated builds, local runs, development runs from the editor (I-204), deploy state and
# local secret files.
GITIGNORE_LINES = ('.mage/build/', '.mage/run/', '.mage/dev/', '.mage/deploy/',
                   '.mage/dev_data/', 'services/*/.env*')
_NAME = re.compile(r'^[a-z0-9][a-z0-9-]*$')


class DefinitionError(ValueError):
    pass


def definitions_path(repo_path: str) -> Path:
    """The earlier single file."""
    return Path(repo_path) / LEGACY_FILE


def services_path(repo_path: str) -> Path:
    return Path(repo_path) / SERVICES_DIR


def service_path(repo_path: str, name: str) -> Path:
    return services_path(repo_path) / name


def service_file(repo_path: str, name: str) -> Path:
    return service_path(repo_path, name) / SERVICE_FILE


def _load_legacy(repo_path: str) -> Dict[str, Dict]:
    path = definitions_path(repo_path)
    if not path.is_file():
        return {}
    try:
        content = yaml.safe_load(path.read_text(encoding='utf-8')) or {}
    except yaml.YAMLError as error:
        raise DefinitionError(f'{LEGACY_FILE} is not valid YAML: {error}')
    services = content.get('services') or {}
    if not isinstance(services, dict):
        raise DefinitionError(f'{LEGACY_FILE}: services must map each name to its settings.')
    return {str(name): normalize(name, value or {}) for name, value in services.items()}


def _load_folder(repo_path: str) -> Dict[str, Dict]:
    definitions = {}
    root = services_path(repo_path)
    if not root.is_dir():
        return definitions
    for path in sorted(root.glob(f'*/{SERVICE_FILE}')):
        name = path.parent.name
        label = f'{SERVICES_DIR}/{name}/{SERVICE_FILE}'
        try:
            content = yaml.safe_load(path.read_text(encoding='utf-8')) or {}
        except yaml.YAMLError as error:
            raise DefinitionError(f'{label} is not valid YAML: {error}')
        if not isinstance(content, dict):
            raise DefinitionError(f'{label} must be a mapping of settings.')
        written = content.pop('name', name)
        if written != name:
            raise DefinitionError(
                f'{label} says name: {written}, but its folder is {name}; rename one to match.'
            )
        definitions[name] = normalize(name, content)
    return definitions


def load_definitions(repo_path: str) -> Dict[str, Dict]:
    """Every service: those in services/<name>/service.yaml, then those still only in the
    earlier pipeline_services.yaml."""
    definitions = _load_legacy(repo_path)
    definitions.update(_load_folder(repo_path))
    return dict(sorted(definitions.items()))


def location(repo_path: str, name: str) -> str:
    """Where a service is saved, relative to the project."""
    if service_file(repo_path, name).is_file():
        return f'{SERVICES_DIR}/{name}/{SERVICE_FILE}'
    return LEGACY_FILE


def load_definition(repo_path: str, name: str) -> Dict:
    definitions = load_definitions(repo_path)
    if name not in definitions:
        known = ', '.join(sorted(definitions)) or 'none'
        raise DefinitionError(
            f'{FILE_NAME} has no service {name}; the services are: {known}.'
        )
    return definitions[name]


# Addresses MLflow reads models from: a server, or a database or folder it opens itself.
REGISTRY_URL = re.compile(
    r'^(https?://[^\s/:]+|(databricks(-uc)?|uc|sqlite|postgresql|mysql|mssql|file):)\S*$', re.I,
)


def normalize(name: str, value: Dict) -> Dict:
    """A service's settings with every key, checked for types."""
    if not isinstance(value, dict):
        raise DefinitionError(f'Service {name}: its settings must be a mapping.')
    pipelines = value.get('pipelines') or []
    include = value.get('include') or []
    max_runs = value.get('max_runs')
    models = value.get('models') or []
    registry = value.get('model_registry') or None
    if not isinstance(pipelines, list) or not all(isinstance(p, str) for p in pipelines):
        raise DefinitionError(f'Service {name}: pipelines must be a list of pipeline names.')
    if not isinstance(include, list) or not all(isinstance(i, str) for i in include):
        raise DefinitionError(f'Service {name}: include must be a list of project paths.')
    if max_runs is not None and (not isinstance(max_runs, int) or max_runs < 1):
        raise DefinitionError(f'Service {name}: max_runs must be a whole number above 0.')
    if not isinstance(models, list) or not all(
        isinstance(m, dict) and isinstance(m.get('name'), str) and isinstance(m.get('uri'), str)
        and m['name'] and m['uri']
        for m in models
    ):
        raise DefinitionError(
            f'Service {name}: models must be a list of {{name, uri}}, such as '
            '{name: churn, uri: "models:/churn@champion"}.'
        )
    for model in models:
        problem = (_challenger_problem(model) or _rollout_problem(model)
                   or _audit_problem(model))
        if problem:
            raise DefinitionError(f"Service {name}: model {model['name']}: {problem}")
    alerts = _alerts(name, value.get('alerts'))
    engine = value.get('engine') or 'mage'
    if engine not in ENGINES:
        raise DefinitionError(f'Service {name}: engine is mage (the default) or spark, '
                              f'not {engine!r}.')
    if engine == 'spark' and (len(pipelines) != 1 or models):
        raise DefinitionError(
            f'Service {name}: a Spark service runs one streaming pipeline, without models; '
            'models are served by MageML\'s engine.'
        )
    platforms = value.get('platforms') or []
    if not isinstance(platforms, list) or not all(isinstance(p, str) for p in platforms):
        raise DefinitionError(f'Service {name}: platforms must be a list, such as '
                              '[linux/amd64, linux/arm64].')
    unsupported = [p for p in platforms if p not in SUPPORTED_PLATFORMS]
    if unsupported:
        raise DefinitionError(
            f'Service {name}: {", ".join(unsupported)} is not a platform services build for. '
            f'They run on {" and ".join(SUPPORTED_PLATFORMS)}: Polars, pyarrow and the engine '
            'publish no builds for other platforms.')
    if registry is not None and (
        not isinstance(registry, str) or not REGISTRY_URL.match(registry.strip())
    ):
        raise DefinitionError(
            f'Service {name}: model_registry must be the address of an MLflow tracking '
            f'server, such as http://mlflow:5000; got {registry!r}.'
        )
    return dict(
        description=value.get('description') or '',
        engine=engine,
        include=list(include),
        max_runs=max_runs,
        alerts=alerts,
        platforms=list(dict.fromkeys(platforms)),
        model_registry=registry.strip() if registry else None,
        models=[_model(m) for m in models],
        pipelines=list(dict.fromkeys(pipelines)),
    )


# What runs a service: MageML's engine, or Spark Structured Streaming (one stream).
ENGINES = ('mage', 'spark')

# The share of inputs challengers score when the definition does not say.
DEFAULT_SHADOW_SAMPLE = 0.1


def _challenger_problem(model: Dict) -> Optional[str]:
    challengers = model.get('challengers') or []
    if not isinstance(challengers, list) or not all(
        isinstance(c, dict) and isinstance(c.get('name'), str) and isinstance(c.get('uri'), str)
        and re.match(r'^[A-Za-z0-9_.-]+$', c['name']) and c['uri']
        for c in challengers
    ):
        return ('challengers must be a list of {name, uri}, names of letters, digits, ".", "_" '
                'and "-", such as {name: v4, uri: "models:/churn/4"}.')
    if len({c['name'] for c in challengers}) != len(challengers):
        return 'two challengers have the same name.'
    shadow = model.get('shadow') or {}
    sample = shadow.get('sample', DEFAULT_SHADOW_SAMPLE) if isinstance(shadow, dict) else None
    if isinstance(sample, bool) or not isinstance(sample, (int, float)) or not 0 < sample <= 1:
        return 'shadow.sample must be a share of inputs above 0 and at most 1, such as 0.25.'
    return None


# Where exported services run: every dependency (Polars, pyarrow, the Rust engine) publishes
# builds for these.
SUPPORTED_PLATFORMS = ('linux/amd64', 'linux/arm64')
ALERT_KINDS = ('run_failed', 'run_late', 'stream_stopped', 'stream_lag', 'monitor_failed',
               'model_rollout')
CHANNEL_KINDS = ('slack', 'teams', 'google_chat', 'discord', 'webhook', 'email')
_ENV_NAME = re.compile(r'^[A-Z][A-Z0-9_]*$')


def _alerts(name: str, value) -> Optional[Dict]:
    """The service's alert settings, checked; None without any."""
    if value is None:
        return None

    def problem(text):
        return DefinitionError(f'Service {name}: alerts: {text}')

    if not isinstance(value, dict):
        raise problem('must be a mapping with channels, such as '
                      '{channels: [{kind: slack, url_env: SLACK_WEBHOOK_URL}]}.')
    kinds = value.get('on', list(ALERT_KINDS))
    if not isinstance(kinds, list) or any(k not in ALERT_KINDS for k in kinds):
        raise problem(f'on lists alerts among {", ".join(ALERT_KINDS)}.')
    channels = value.get('channels') or []
    if not isinstance(channels, list) or not channels:
        raise problem('need at least one channel.')
    for channel in channels:
        if not isinstance(channel, dict) or channel.get('kind') not in CHANNEL_KINDS:
            raise problem(f'a channel kind is one of {", ".join(CHANNEL_KINDS)}.')
        if 'url' in channel:
            raise problem('a channel names the variable holding its URL (url_env), not the '
                          'URL: a webhook URL is a credential and would be in Git and the '
                          'image.')
        if not _ENV_NAME.match(str(channel.get('url_env') or '')):
            raise problem('url_env is an environment variable name, such as '
                          'SLACK_WEBHOOK_URL.')
    out = dict(on=list(kinds),
               channels=[dict(kind=c['kind'], url_env=c['url_env']) for c in channels])
    for field, kind in (('cooldown_minutes', int), ('run_minutes', (int, float)),
                        ('stream_lag', int)):
        if value.get(field) is None:
            continue
        number = value[field]
        if isinstance(number, bool) or not isinstance(number, kind) or number < 0:
            raise problem(f'{field} must be a number of at least 0.')
        out[field] = number
    return out


ROLLOUT_KEYS = {'challenger', 'steps', 'hold', 'min_rows', 'gates', 'promote'}
GATE_KEYS = {'max_error_rate', 'max_latency_ratio', 'min_agreement', 'max_mean_diff'}
DEFAULT_ROLLOUT = dict(steps=[0.05, 0.25, 0.5, 1.0], hold='15m', min_rows=500,
                       gates=dict(max_error_rate=0.01, max_latency_ratio=1.5),
                       promote='auto')


def _rollout_problem(model: Dict) -> Optional[str]:
    """What is wrong with the model's rollout (ROLLOUTS.md), or None."""
    rollout = model.get('rollout')
    if rollout is None:
        return None
    if not isinstance(rollout, dict) or set(rollout) - ROLLOUT_KEYS:
        return f'rollout takes {", ".join(sorted(ROLLOUT_KEYS))}.'
    names = [c.get('name') for c in model.get('challengers') or [] if isinstance(c, dict)]
    if rollout.get('challenger') not in names:
        return ('rollout.challenger names one of the model\'s challengers'
                + (f' ({", ".join(names)}).' if names else '; it has none.'))
    steps = rollout.get('steps', DEFAULT_ROLLOUT['steps'])
    if (not isinstance(steps, list) or not steps
            or any(isinstance(v, bool) or not isinstance(v, (int, float)) or not 0 < v <= 1
                   for v in steps)
            or any(a >= b for a, b in zip(steps, steps[1:]))):
        return 'rollout.steps are rising shares above 0 and at most 1, such as [0.05, 0.25, 1].'
    try:
        _rollout_seconds(rollout.get('hold', DEFAULT_ROLLOUT['hold']))
    except ValueError as error:
        return f'rollout.hold: {error}'
    min_rows = rollout.get('min_rows', DEFAULT_ROLLOUT['min_rows'])
    if isinstance(min_rows, bool) or not isinstance(min_rows, int) or min_rows < 1:
        return 'rollout.min_rows is a whole number of rows, at least 1.'
    gates = rollout.get('gates', DEFAULT_ROLLOUT['gates'])
    if not isinstance(gates, dict) or set(gates) - GATE_KEYS or any(
            isinstance(v, bool) or not isinstance(v, (int, float)) or v < 0
            for v in gates.values()):
        return f'rollout.gates are numbers among {", ".join(sorted(GATE_KEYS))}.'
    if rollout.get('promote', 'auto') not in ('auto', 'manual'):
        return 'rollout.promote is auto or manual.'
    return None


def _rollout_seconds(value) -> float:
    if isinstance(value, bool):
        raise ValueError('a duration such as 15m, 1h or 900 (seconds).')
    if isinstance(value, (int, float)) and value >= 0:
        return float(value)
    match = re.fullmatch(r'\s*(\d+(?:\.\d+)?)\s*([smhd])\s*', str(value))
    if not match:
        raise ValueError('a duration such as 15m, 1h or 900 (seconds).')
    return float(match.group(1)) * {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}[match.group(2)]


def rollout_settings(model: Dict) -> Dict:
    """The rollout with its defaults, the hold in seconds, as the engine reads it."""
    rollout = model['rollout']
    return dict(
        challenger=rollout['challenger'],
        steps=[float(v) for v in rollout.get('steps', DEFAULT_ROLLOUT['steps'])],
        hold_seconds=_rollout_seconds(rollout.get('hold', DEFAULT_ROLLOUT['hold'])),
        min_rows=int(rollout.get('min_rows', DEFAULT_ROLLOUT['min_rows'])),
        gates={k: float(v) for k, v in
               rollout.get('gates', DEFAULT_ROLLOUT['gates']).items()},
        promote=rollout.get('promote', 'auto'),
    )


def _audit_problem(model: Dict) -> Optional[str]:
    audit = model.get('audit')
    if audit is None:
        return None
    if not isinstance(audit, dict):
        return 'audit must be a mapping, such as {features: values, mask: [ssn], reasons: 3}.'
    if audit.get('features', 'values') not in ('values', 'hash', 'none'):
        return 'audit.features is values, hash or none.'
    for field in ('mask', 'hash'):
        columns = audit.get(field) or []
        if not isinstance(columns, list) or not all(isinstance(c, str) for c in columns):
            return f'audit.{field} must be a list of column names.'
    reasons = audit.get('reasons', 0)
    if isinstance(reasons, bool) or not isinstance(reasons, int) or not 0 <= reasons <= 50:
        return 'audit.reasons is the number of top features per score, 0 to 50.'
    return None


def _model(model: Dict) -> Dict:
    out = dict(name=model['name'], uri=model['uri'])
    if model.get('audit') is not None:
        audit = model['audit']
        out['audit'] = dict(features=audit.get('features', 'values'),
                            mask=list(audit.get('mask') or []),
                            hash=list(audit.get('hash') or []),
                            reasons=int(audit.get('reasons', 0)))
    if model.get('challengers'):
        out['challengers'] = [dict(name=c['name'], uri=c['uri']) for c in model['challengers']]
        out['shadow'] = dict(sample=float(
            (model.get('shadow') or {}).get('sample', DEFAULT_SHADOW_SAMPLE)))
    if model.get('rollout') is not None:
        # As written; the export reads it with its defaults (rollout_settings).
        out['rollout'] = dict(model['rollout'])
    return out


def save_definition(
    repo_path: str,
    name: str,
    value: Dict,
    previous_name: Optional[str] = None,
) -> Dict:
    """
    Saves a service to services/<name>/service.yaml, renaming it (its folder, environments
    and lock included) from previous_name when given. A service still in the earlier
    pipeline_services.yaml moves to its folder.
    """
    if not isinstance(name, str) or not _NAME.match(name):
        raise DefinitionError(
            f'{name!r} is not a service name: use lowercase letters, digits and -.'
        )
    definitions = load_definitions(repo_path)
    renaming = previous_name and previous_name != name
    if renaming and name in definitions:
        raise DefinitionError(f'A service named {name} already exists.')
    normalized = normalize(name, value)
    if renaming and service_path(repo_path, previous_name).is_dir():
        os.replace(service_path(repo_path, previous_name), service_path(repo_path, name))
    _write_service(repo_path, name, normalized)
    _remove_legacy(repo_path, [name] + ([previous_name] if renaming else []))
    return normalized


def delete_definition(repo_path: str, name: str) -> bool:
    """Deletes a service's definition and lock; other files in its folder stay."""
    found = _remove_legacy(repo_path, [name])
    folder = service_path(repo_path, name)
    for file_name in (SERVICE_FILE, LOCK_FILE):
        path = folder / file_name
        if path.is_file():
            path.unlink()
            found = True
    environments = folder / ENVIRONMENTS_DIR
    if (environments / 'dev.yaml').is_file() and \
            (environments / 'dev.yaml').read_text(encoding='utf-8') == DEV_ENVIRONMENT:
        (environments / 'dev.yaml').unlink()
    for directory in (environments, folder):
        if directory.is_dir() and not any(directory.iterdir()):
            directory.rmdir()
    return found


def migrate(repo_path: str) -> List[str]:
    """Moves every service of pipeline_services.yaml to its folder; returns their names."""
    legacy = _load_legacy(repo_path)
    folder = _load_folder(repo_path)
    moved = []
    for name, value in legacy.items():
        if name not in folder:
            _write_service(repo_path, name, value)
            moved.append(name)
    _remove_legacy(repo_path, list(legacy))
    return moved


def scaffold(repo_path: str, name: str) -> List[Path]:
    """The files a new service starts with besides service.yaml; existing files are kept."""
    written = []
    dev = service_path(repo_path, name) / ENVIRONMENTS_DIR / 'dev.yaml'
    if not dev.exists():
        dev.parent.mkdir(parents=True, exist_ok=True)
        dev.write_text(DEV_ENVIRONMENT, encoding='utf-8')
        written.append(dev)
    return written


def _compact(value: Dict) -> Dict:
    """The settings as written: empty and default values left out."""
    out = dict(pipelines=value['pipelines'])
    if value.get('engine', 'mage') != 'mage':
        out['engine'] = value['engine']
    if value.get('description'):
        out['description'] = value['description']
    if value.get('max_runs'):
        out['max_runs'] = value['max_runs']
    if value.get('include'):
        out['include'] = value['include']
    if value.get('model_registry'):
        out['model_registry'] = value['model_registry']
    if value.get('models'):
        out['models'] = value['models']
    if value.get('alerts'):
        out['alerts'] = value['alerts']
    if value.get('platforms'):
        out['platforms'] = value['platforms']
    return out


def _atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(text, encoding='utf-8')
    os.replace(temporary, path)


def _write_service(repo_path: str, name: str, value: Dict) -> None:
    body = yaml.safe_dump(
        dict(name=name, **_compact(value)), sort_keys=False, default_flow_style=False,
    )
    _atomic_write(service_file(repo_path, name), SERVICE_HEADER + body)
    ensure_gitignore(repo_path)


def _remove_legacy(repo_path: str, names: List[str]) -> bool:
    """Removes services from pipeline_services.yaml; deletes the file when none is left."""
    path = definitions_path(repo_path)
    if not path.is_file():
        return False
    legacy = _load_legacy(repo_path)
    removed = False
    for name in names:
        if name in legacy:
            legacy.pop(name)
            removed = True
    if not removed:
        return False
    if legacy:
        body = yaml.safe_dump(
            dict(services={n: _compact(v) for n, v in sorted(legacy.items())}),
            sort_keys=False,
            default_flow_style=False,
        )
        _atomic_write(path, HEADER + body)
    else:
        path.unlink()
    return True


def ensure_gitignore(repo_path: str) -> None:
    """Generated builds and local secret files stay out of Git."""
    path = Path(repo_path) / '.gitignore'
    existing = path.read_text(encoding='utf-8').splitlines() if path.is_file() else []
    missing = [line for line in GITIGNORE_LINES if line not in existing]
    if missing:
        text = path.read_text(encoding='utf-8') if path.is_file() else ''
        if text and not text.endswith('\n'):
            text += '\n'
        path.write_text(text + '# MageML services and streams: generated files and local secrets\n'
                        + '\n'.join(missing) + '\n', encoding='utf-8')


def summarize(name: str, value: Dict, repo_path: Optional[str] = None) -> Dict:
    summary = dict(name=name, **value)
    if repo_path:
        summary['path'] = location(repo_path, name)
    return summary


def names(repo_path: str) -> List[str]:
    return sorted(load_definitions(repo_path))
