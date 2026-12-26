"""
Connection settings a service reads: io_config.yaml profiles compiled with their env_var()
references kept, the environment variables and secrets the project's files read.
"""
import ast
import json
import re
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set, Tuple, Union

import yaml

from mage_ai.pipeline_services.secrets import (
    CLOUD_SECRET_FUNCTIONS,
    cloud_secret_source,
    cloud_secret_variable_name,
    secret_variable_name,
)

from .base import Capture

# Settings that hold secrets: written as env_var() references, never as values.
SECRET_SETTINGS = {
    ('sasl_config', 'password'), ('sasl_config', 'oauth_client_secret'),
    ('ssl_config', 'password'), ('signature', 'secret'),
    ('serde_config', 'schema_registry_password'),
}
# Top-level settings that hold secrets (RabbitMQ's password).
SECRET_KEYS = {'password'}


VARIABLE_MARK = re.compile(r'__mage_var_([0-9a-f]+)__')
# Rust code that reads the io_config profile the service passes in MAGE_IO_CONFIG.
READS_IO_CONFIG = re.compile(r'Postgres::connect\(\s*\)|MAGE_IO_CONFIG')


def _variable_mark(name: str, default=None) -> str:
    reference = dict(env=name) if default is None else dict(env=name, default=default)
    return f'__mage_var_{json.dumps(reference).encode().hex()}__'


def _io_config_parts(value):
    """value with each text that reads variables replaced by {"$parts": [...]}."""
    if isinstance(value, dict):
        return {str(k): _io_config_parts(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_io_config_parts(v) for v in value]
    if not isinstance(value, str) or not VARIABLE_MARK.search(value):
        return value
    parts, position = [], 0
    for match in VARIABLE_MARK.finditer(value):
        if match.start() > position:
            parts.append(value[position:match.start()])
        parts.append(json.loads(bytes.fromhex(match.group(1))))
        position = match.end()
    if position < len(value):
        parts.append(value[position:])
    return {'$parts': parts}


def compile_io_config(text: str, profile: str) -> Optional[Dict]:
    """
    The io_config.yaml profile with env_var() and mage_secret_var() kept as references
    the service fills in at run time, so no secret is written into the service. None when
    there is no such profile. Raises ValueError for templates a service can't fill in.
    """
    import jinja2
    import yaml

    def unsupported(name):
        def function(*args, **kwargs):
            raise ValueError(
                f'io_config.yaml uses {name}(), which services can\'t fill in for Rust '
                'blocks; read the value with env_var() and set it in the service\'s '
                'environment or with MAGE_SERVICE_SECRETS.'
            )
        return function

    environment = jinja2.Environment(undefined=jinja2.StrictUndefined)
    try:
        rendered = environment.from_string(text).render(
            env_var=_variable_mark,
            mage_secret_var=lambda name: _variable_mark(secret_variable_name(name)),
            **_cloud_secret_marks(),
            json_value=unsupported('json_value'),
        )
    except jinja2.TemplateError as error:
        raise ValueError(f'io_config.yaml has a template services can\'t fill in: {error}')
    config = yaml.safe_load(rendered) or {}
    settings = config.get(profile) if isinstance(config, dict) else None
    if not isinstance(settings, dict):
        return None
    return {k: v for k, v in _io_config_parts(settings).items() if v is not None}


def _rust_io_config(
    block, path: Path, project: Path, problems: List[str], where: str,
) -> Optional[Dict]:
    """The profile a Rust block gets in MAGE_IO_CONFIG, as Mage passes it when it runs."""
    config_path = project / 'io_config.yaml'
    if not config_path.is_file():
        return None
    profile = (block.configuration or {}).get('data_provider_profile') or 'default'
    try:
        return compile_io_config(config_path.read_text(encoding='utf-8'), profile)
    except Exception as error:
        # Only blocks that read the profile need it.
        if READS_IO_CONFIG.search(path.read_text(encoding='utf-8', errors='replace')):
            problems.append(f'{where}: {error}')
        return None


SECRET_HINTS = ('PASS', 'SECRET', 'TOKEN', 'KEY', 'CREDENTIAL', 'PRIVATE', 'AUTH')
ENV_VAR_TEMPLATE = re.compile(r"""env_var\(\s*['"]([A-Za-z_][A-Za-z0-9_]*)['"]""")
SECRET_VAR_TEMPLATE = re.compile(r"""mage_secret_var\(\s*['"]([^'"]+)['"]""")
# Cloud secret functions in io_config.yaml or stream settings: aws_secret_var('<id>'),
# azure_secret_var('<name>'), gcp_secret_var('<secret>'[, '<key>']), ibm_secret_var('<id>'
# [, '<field>']). A second argument that is not text (aws_secret_var's cached) is no key.
CLOUD_SECRET_VAR_TEMPLATE = re.compile(
    r"\b(aws|azure|gcp|ibm)_secret_var\(\s*['\"]([^'\"]+)['\"]"
    r"(?:\s*,\s*['\"]([^'\"]+)['\"])?"
)


def _cloud_secret_marks() -> Dict:
    """The cloud secret functions for compiling settings: references to the variables the
    service fetches at start-up."""
    def mark(provider):
        def function(secret_id, *args):
            field = args[0] if args and isinstance(args[0], str) else None
            return _variable_mark(cloud_secret_variable_name(provider, secret_id, field))
        return function
    return {name: mark(provider) for name, provider in CLOUD_SECRET_FUNCTIONS.items()}


def _environment_reads(path: Path, project: Path) -> List[Tuple[str, bool, bool, str]]:
    """(name, required, secret, file) for each environment variable a file reads."""
    label = str(path.relative_to(project))
    text = path.read_text(encoding='utf-8', errors='replace')
    reads = []
    if path.suffix in ('.yaml', '.yml'):
        reads += [(name, False, False) for name in ENV_VAR_TEMPLATE.findall(text)]
        reads += [(secret_variable_name(name), True, True)
                  for name in SECRET_VAR_TEMPLATE.findall(text)]
        reads += [(cloud_secret_variable_name(provider, secret_id, key or None), True, True)
                  for provider, secret_id, key in CLOUD_SECRET_VAR_TEMPLATE.findall(text)]
        return [(n, r, s, label) for n, r, s in reads]
    try:
        tree = ast.parse(text, str(path))
    except SyntaxError:
        return []

    def is_environ(node) -> bool:
        return (isinstance(node, ast.Attribute) and node.attr == 'environ'
                and isinstance(node.value, ast.Name) and node.value.id == 'os')

    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant) \
                and isinstance(node.args[0].value, str):
            func = node.func
            name = node.args[0].value
            if isinstance(func, ast.Attribute) and (
                (func.attr == 'getenv' and isinstance(func.value, ast.Name)
                 and func.value.id == 'os')
                or (func.attr == 'get' and is_environ(func.value))
            ):
                reads.append((name, False, False))
            elif isinstance(func, ast.Name) and func.id == 'env_var':
                reads.append((name, False, False))
        elif isinstance(node, ast.Subscript) and is_environ(node.value) \
                and isinstance(node.slice, ast.Constant) and isinstance(node.slice.value, str):
            reads.append((node.slice.value, True, False))
    return [(n, r, s, label) for n, r, s in reads]


# Code that reads io_config.yaml: Python loaders, SQL blocks, R's database and S3 helpers
# and Rust's io_config profiles.
READS_IO_CONFIG_FILE = re.compile(
    r'io_config|ConfigFileLoader|\b(db_connect|read_sql|write_table|read_s3|write_s3|'
    r's3_filesystem)\(|mage::postgres|Postgres::connect'
)


def _uses_io_config(capture_: Capture) -> bool:
    for path in capture_.files:
        if path.suffix == '.sql':
            return True
        if path.suffix in ('.py', '.r', '.R', '.rs') and READS_IO_CONFIG_FILE.search(
            path.read_text(errors='replace', encoding='utf-8'),
        ):
            return True
    return False


PROFILE_LITERAL = re.compile(r"""['"]([A-Za-z0-9_][A-Za-z0-9_.\-]*)['"]""")
PROFILE_SETTING = re.compile(r'^\s*data_provider_profile:\s*[\'"]?([^\s\'"#]+)', re.M)


def _io_config_profiles(path: Path) -> Dict[str, Set[str]]:
    """{profile: the environment variables its values read} from io_config.yaml."""
    try:
        content = yaml.safe_load(path.read_text(encoding='utf-8', errors='replace')) or {}
    except yaml.YAMLError:
        return {}
    def strings(value) -> Iterable[str]:
        if isinstance(value, str):
            yield value
        elif isinstance(value, dict):
            for item in value.values():
                yield from strings(item)
        elif isinstance(value, list):
            for item in value:
                yield from strings(item)

    profiles = {}
    for name, value in content.items() if isinstance(content, dict) else []:
        if isinstance(value, dict):
            profiles[str(name)] = {
                found for text in strings(value) for found in ENV_VAR_TEMPLATE.findall(text)
            }
    return profiles


def _profiles_used(capture_: Capture, profiles: Iterable[str]) -> Set[str]:
    """
    The io_config.yaml profiles the exported code names: as a string in a block or a module
    (ConfigFileLoader(path, 'warehouse'), mage::postgres profiles, R helpers), or as a SQL
    block's data_provider_profile in its pipeline's metadata.yaml.
    """
    profiles = set(profiles)
    named: Set[str] = set()
    for path in capture_.files:
        if path.suffix in ('.py', '.r', '.R', '.rs', '.sql'):
            named.update(
                PROFILE_LITERAL.findall(path.read_text(errors='replace', encoding='utf-8'))
            )
    for pipeline in capture_.manifest.get('pipelines') or []:
        metadata = capture_.project / 'pipelines' / pipeline['uuid'] / 'metadata.yaml'
        if metadata.is_file():
            text = metadata.read_text(errors='replace', encoding='utf-8')
            named.update(PROFILE_SETTING.findall(text))
            if not pipeline.get('stream') and \
                    any(b['language'] == 'sql' for b in pipeline['blocks']) and \
                    'data_provider_profile' not in text:
                named.add('default')
    return named & profiles


def _environment(capture_: Capture) -> List[Dict]:
    """
    The environment variables the exported code reads. Those of io_config.yaml are
    connection settings, all of them secret: hosts, users and databases as well as
    passwords. Those of a profile the code names are required, since the blocks connect with
    them; those of other profiles are listed as optional, with a note.
    """
    variables: Dict[str, Dict] = {}
    io_config_used = _uses_io_config(capture_)

    def add(name, required, secret, label):
        if name.startswith('MAGE_SERVICE_'):
            return
        entry = variables.setdefault(name, dict(
            name=name, secret=False, required=False, used_by=[],
        ))
        entry['required'] = entry['required'] or required
        entry['secret'] = entry['secret'] or secret or any(
            hint in name.upper() for hint in SECRET_HINTS
        )
        if label not in entry['used_by']:
            entry['used_by'].append(label)

    for path in sorted(capture_.files):
        if path.suffix not in ('.py', '.yaml', '.yml'):
            continue
        if path.name == 'io_config.yaml' and path.parent == capture_.project:
            if not io_config_used:
                # Only the profiles' variables matter, and no exported code reads a profile.
                continue
            profiles = _io_config_profiles(path)
            used = _profiles_used(capture_, profiles)
            for profile in sorted(profiles):
                for name in sorted(profiles[profile]):
                    add(name, profile in used, True, f'io_config.yaml ({profile})')
            unused = sorted(p for p in profiles if p not in used and profiles[p])
            if unused:
                capture_.notes.append(
                    'io_config.yaml profiles no exported block names: '
                    f'{", ".join(unused)}; their variables are listed as optional.'
                )
            # Secrets read with mage_secret_var in io_config.yaml stay required.
            for name, required, secret, label in _environment_reads(path, capture_.project):
                if secret:
                    add(name, required, secret, label)
            continue
        for name, required, secret, label in _environment_reads(path, capture_.project):
            add(name, required, secret, label)
        if path.suffix == '.py':
            for name, required, secret, label in _client_reads(path, capture_.project):
                add(name, required, secret, label)
    # Stream and data integration connector settings: only the engine reads them, so they
    # are not in used_by, which decides what reaches block processes.
    connectors = [connector for stream in capture_.streams
                  for connector in [stream['source'], *stream['sinks']]]
    connectors += [connector for _, connector in capture_.integration_connectors]
    for connector in connectors:
        for name, secret, required in _references(connector['config']):
            if name.startswith('MAGE_SERVICE_'):
                continue
            entry = variables.setdefault(name, dict(
                name=name, secret=False, required=False, used_by=[],
            ))
            entry['required'] = entry['required'] or required
            entry['secret'] = entry['secret'] or secret or any(
                hint in name.upper() for hint in SECRET_HINTS
            )
            entry.setdefault('connectors', [])
            if connector['name'] not in entry['connectors']:
                entry['connectors'].append(connector['name'])
    # Variables of the cloud secret functions: the service fetches them itself.
    for path in sorted(capture_.files | capture_.stream_files):
        if path.suffix not in ('.yaml', '.yml') or not path.is_file():
            continue
        text = path.read_text(errors='replace', encoding='utf-8')
        for provider, secret_id, key in CLOUD_SECRET_VAR_TEMPLATE.findall(text):
            name = cloud_secret_variable_name(provider, secret_id, key or None)
            if name in variables:
                variables[name]['source'] = cloud_secret_source(provider, secret_id, key or None)
    return [variables[name] for name in sorted(variables)]


def _references(value, path: Tuple[str, ...] = ()) -> List[Tuple[str, bool, bool]]:
    """(variable, secret, required) for each environment reference in connector settings."""
    found: List[Tuple[str, bool, bool]] = []
    if isinstance(value, dict) and '$parts' in value:
        secret = (tuple(path[-2:]) in SECRET_SETTINGS
                  or (len(path) == 1 and path[0] in SECRET_KEYS))
        for part in value['$parts']:
            if isinstance(part, dict) and part.get('env'):
                found.append((part['env'], secret, 'default' not in part))
    elif isinstance(value, dict):
        for key, item in value.items():
            found.extend(_references(item, path + (str(key),)))
    elif isinstance(value, list):
        for item in value:
            found.extend(_references(item, path))
    return found


# Variables MageML's own clients read when a block does not pass the value: (module, class,
# argument that replaces the variable, [(variable, required, secret)]).
CLIENT_VARIABLES = (
    ('mage_ai.feature_stores.feast', 'FeastClient', 'url',
     [('FEAST_URL', True, False), ('FEAST_TOKEN', False, True)]),
)


def _client_reads(path: Path, project: Path) -> List[Tuple[str, bool, bool, str]]:
    """The variables of the MageML clients a file uses, such as FeastClient's FEAST_URL."""
    try:
        text = path.read_text(encoding='utf-8')
    except (OSError, UnicodeDecodeError):
        return []
    reads = []
    for module, name, argument, names in CLIENT_VARIABLES:
        if module not in text or f'{name}(' not in text:
            continue
        passed = re.search(rf'{name}\([^)]*\b{argument}\s*=', text) is not None
        label = f'{name} in {path.relative_to(project)}'
        for variable, required, secret in names:
            reads.append((variable, required and not passed, secret, label))
    return reads


def _import_nodes(path: Path) -> List[Union[ast.Import, ast.ImportFrom]]:
    try:
        tree = ast.parse(path.read_text(encoding='utf-8'), str(path))
    except (SyntaxError, UnicodeDecodeError):
        return []
    return [node for node in ast.walk(tree) if isinstance(node, (ast.Import, ast.ImportFrom))]


def _imports(path: Path) -> Set[str]:
    """The modules a file imports."""
    names = set()
    for node in _import_nodes(path):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif node.module and node.level == 0:
            names.add(node.module)
    return names


def _imported_names(path: Path) -> Set[Tuple[str, str]]:
    """
    What a file imports as `from module import name`, as (module, name). The name can be a
    module itself: `from project import helpers`, `from google.cloud import storage`.
    """
    return {(node.module, alias.name) for node in _import_nodes(path)
            if isinstance(node, ast.ImportFrom) and node.module and node.level == 0
            for alias in node.names if alias.name != '*'}
