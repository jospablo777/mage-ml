"""
Typed run variables: a pipeline declares the variables its runs take, in metadata.yaml:

    variables:            # the defaults, as before
      shift: 0
    variable_types:
      shift: {type: number, min: 0, max: 5, description: How far the amounts move.}
      region: {type: choice, values: [eu, us], required: true}
      day: date           # the type alone

Types: string (pattern, min_length, max_length), integer and number (min, max), boolean,
date (YYYY-MM-DD), datetime (ISO 8601), choice (values), list (items: a scalar type) and
json (an object or a list). Any type takes required and description.

A run's variables are its pipeline's variables, then its trigger's, then its own. Before
a run is created (Run@once, the API, API triggers, trigger_pipeline) they are checked and
a run with a wrong value is refused with every problem named; values sent as text
("3", "true", "2026-12-01") become their type. Scheduled runs and backfills are checked
when they start: a wrong value fails the run before any block runs. Variables without a
declared type pass as they are.

Dates and date-times stay ISO strings, so every block language reads them the same way.
"""
import json
import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import dateutil.parser

from mage_ai.shared.flags import FlagError, flag

CONFIG_KEY = 'variable_types'
TYPES = ('string', 'integer', 'number', 'boolean', 'date', 'datetime', 'choice', 'list',
         'json')
SCALARS = ('string', 'integer', 'number', 'boolean', 'date', 'datetime')
OPTIONS = {
    'string': {'pattern', 'min_length', 'max_length'},
    'integer': {'min', 'max'},
    'number': {'min', 'max'},
    'choice': {'values'},
    'list': {'items'},
}
COMMON = {'type', 'required', 'description'}
TRUE, FALSE = ('true', 'yes', '1', 'on'), ('false', 'no', '0', 'off')


class RunVariableError(ValueError):
    def __init__(self, problems: List[str]):
        self.problems = problems
        super().__init__(' '.join(problems))


@dataclass
class VariableType:
    name: str
    type: str
    required: bool = False
    description: str = ''
    options: Dict[str, Any] = field(default_factory=dict)


def manual_run_defaults(variables: Dict) -> Dict:
    """
    The trigger variables a run without a schedule gets (the editor, mage run), so blocks
    written for scheduled runs, such as a template reading
    kwargs['execution_date'] - timedelta(days=1), run there too: execution_date is now, in
    UTC as scheduled runs have it, and the interval is the day from it. Variables already
    set (--var execution_date=...) are kept. mage run gave none, and such blocks failed with
    KeyError: 'execution_date' (I-1067).
    """
    if 'execution_date' in variables:
        return variables
    now = datetime.now(timezone.utc)
    defaults = dict(
        execution_date=now,
        interval_end_datetime=now + timedelta(days=1),
        interval_seconds=None,
        interval_start_datetime=now,
        interval_start_datetime_previous=None,
    )
    return {**defaults, **variables}


def parse(raw: Optional[Dict]) -> Dict[str, VariableType]:
    """The declared types by variable; RunVariableError names every wrong declaration."""
    if not raw:
        return {}
    if not isinstance(raw, dict):
        raise RunVariableError([f'{CONFIG_KEY} maps variable names to their types.'])
    types, problems = {}, []
    for name, spec in raw.items():
        if isinstance(spec, str):
            spec = {'type': spec}
        if not isinstance(spec, dict):
            problems.append(f'The type of variable {name} is a type name or a mapping.')
            continue
        kind = spec.get('type')
        if kind not in TYPES:
            problems.append(f'Variable {name} has type {kind!r}; types: {", ".join(TYPES)}.')
            continue
        unknown = set(spec) - COMMON - OPTIONS.get(kind, set())
        if unknown:
            problems.append(f'Variable {name} ({kind}) does not take '
                            f'{", ".join(sorted(unknown))}.')
            continue
        options = {k: v for k, v in spec.items() if k not in COMMON}
        problem = _check_options(name, kind, options)
        if problem:
            problems.append(problem)
            continue
        try:
            required = flag(spec.get('required'), False, f'The required of variable {name}')
        except FlagError as error:
            problems.append(str(error))
            continue
        types[str(name)] = VariableType(
            name=str(name), type=kind, required=required,
            description=str(spec.get('description') or ''), options=options,
        )
    if problems:
        raise RunVariableError(problems)
    return types


def _check_options(name: str, kind: str, options: Dict) -> Optional[str]:
    if kind == 'choice':
        values = options.get('values')
        if not isinstance(values, list) or not values:
            return f'Variable {name} (choice) needs values: a list.'
    if kind == 'list' and options.get('items', 'string') not in SCALARS:
        return f'The items of variable {name} are one of {", ".join(SCALARS)}.'
    for key in ('min', 'max'):
        if key in options and (isinstance(options[key], bool)
                               or not isinstance(options[key], (int, float))):
            return f'The {key} of variable {name} is a number.'
    for key in ('min_length', 'max_length'):
        if key in options and (isinstance(options[key], bool)
                               or not isinstance(options[key], int) or options[key] < 0):
            return f'The {key} of variable {name} is a whole number.'
    if 'pattern' in options:
        try:
            re.compile(str(options['pattern']))
        except re.error as error:
            return f'The pattern of variable {name} is not a regular expression: {error}.'
    return None


def types_of(pipeline) -> Dict[str, VariableType]:
    raw = getattr(pipeline, CONFIG_KEY, None)
    # What YAML can hold; anything else (a stand-in object) declares nothing.
    if not isinstance(raw, (dict, list, str, int, float)):
        return {}
    return parse(raw)


def _empty(value) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == '')


def coerce(spec: VariableType, value):
    """The value as its type; ValueError says why it is not one."""
    kind, options = spec.type, spec.options
    if kind == 'list':
        items = value
        if isinstance(value, str):
            text = value.strip()
            items = json.loads(text) if text.startswith('[') else \
                [part.strip() for part in text.split(',') if part.strip()]
        if not isinstance(items, list):
            raise ValueError('is not a list')
        item = VariableType(spec.name, options.get('items', 'string'))
        out = []
        for position, element in enumerate(items):
            try:
                out.append(coerce(item, element))
            except ValueError as error:
                raise ValueError(f'item {position} {error}')
        return out
    if kind == 'json':
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError:
                raise ValueError('is not JSON')
        if not isinstance(value, (dict, list)):
            raise ValueError('is not a JSON object or list')
        return value
    if isinstance(value, (dict, list)):
        raise ValueError(f'is not {"an" if kind == "integer" else "a"} {kind}')
    if kind == 'string':
        text = value if isinstance(value, str) else str(value)
        if 'min_length' in options and len(text) < options['min_length']:
            raise ValueError(f'is shorter than {options["min_length"]} characters')
        if 'max_length' in options and len(text) > options['max_length']:
            raise ValueError(f'is longer than {options["max_length"]} characters')
        if 'pattern' in options and not re.fullmatch(str(options['pattern']), text):
            raise ValueError(f'does not match {options["pattern"]}')
        return text
    if kind == 'boolean':
        if isinstance(value, bool):
            return value
        text = str(value).strip().lower()
        if text in TRUE:
            return True
        if text in FALSE:
            return False
        raise ValueError('is not true or false')
    if kind in ('integer', 'number'):
        number = _number(value, kind)
        if 'min' in options and number < options['min']:
            raise ValueError(f'is less than {options["min"]}')
        if 'max' in options and number > options['max']:
            raise ValueError(f'is more than {options["max"]}')
        return number
    if kind == 'date':
        if isinstance(value, datetime):
            return value.date().isoformat()
        if isinstance(value, date):
            return value.isoformat()
        try:
            return date.fromisoformat(str(value).strip()).isoformat()
        except ValueError:
            raise ValueError('is not a date (YYYY-MM-DD)')
    if kind == 'datetime':
        if isinstance(value, datetime):
            return value.isoformat()
        if isinstance(value, date):
            return datetime(value.year, value.month, value.day).isoformat()
        try:
            return dateutil.parser.isoparse(str(value).strip()).isoformat()
        except ValueError:
            raise ValueError('is not an ISO 8601 date-time')
    if kind == 'choice':
        for allowed in options['values']:
            if value == allowed or str(value) == str(allowed):
                return allowed
        raise ValueError(f'is not one of {", ".join(str(v) for v in options["values"])}')
    raise ValueError(f'has the unknown type {kind}')


def _number(value, kind: str):
    if isinstance(value, bool):
        raise ValueError(f'is not an {kind}' if kind == 'integer' else 'is not a number')
    if isinstance(value, str):
        text = value.strip()
        try:
            value = int(text) if re.fullmatch(r'[+-]?\d+', text) else float(text)
        except ValueError:
            value = None
    if isinstance(value, float) and not math.isfinite(value):
        value = None
    if kind == 'integer':
        if isinstance(value, float) and value.is_integer():
            return int(value)
        if isinstance(value, int):
            return value
        raise ValueError('is not an integer')
    if isinstance(value, (int, float)):
        return value
    raise ValueError('is not a number')


# Variables a run may have without the pipeline declaring them: those of triggered runs, and
# MageML's own.
_RUN_VARIABLES = frozenset((
    'context', 'ds', 'env', 'event', 'execution_date', 'execution_partition', 'hr',
    'interval_end_datetime', 'interval_seconds', 'interval_start_datetime',
    'interval_start_datetime_previous', 'pipeline_run_id', 'pipeline_uuid', 'run_id',
))


def unknown_variables(pipeline, variables: Optional[Dict]) -> List[str]:
    """
    A warning for each variable given to a run that its pipeline neither declares nor reads:
    with CENSUS_YEARS for CENSUS_YEAR the run used the default and ended well (F-45). Only for
    a pipeline that declares some, and not for a name in the code of its blocks: a block can
    read a variable that nobody declared.
    """
    import difflib

    declared = set(getattr(pipeline, 'variables', None) or {}) | set(types_of(pipeline))
    unknown = [str(name) for name in variables or {} if name not in declared
               and name not in _RUN_VARIABLES and not str(name).startswith('_')]
    if not declared or not unknown:
        return []
    code = '\n'.join(block.content or '' for block in pipeline.blocks_by_uuid.values())
    warnings = []
    for name in unknown:
        if re.search(rf'\b{re.escape(name)}\b', code):
            continue
        text = f'Pipeline {pipeline.uuid} has no variable {name}, and its blocks do not read it.'
        by_folded = {known.casefold(): known for known in map(str, sorted(declared))}
        close = difflib.get_close_matches(name.casefold(), by_folded, n=1)
        text += f' Did you mean {by_folded[close[0]]}?' if close else \
            f' Its variables: {", ".join(sorted(map(str, declared)))}.'
        warnings.append(text)
    return warnings


def check(types: Dict[str, VariableType], variables: Dict, require: bool = True) -> Dict:
    """
    The typed values of the declared variables in variables (those it has); raises
    RunVariableError with every problem. require=False skips the required check, for a
    trigger whose runs get the rest from their callers.
    """
    typed, problems = {}, []
    variables = variables or {}
    for name, spec in types.items():
        value = variables.get(name)
        if _empty(value):
            if require and spec.required:
                problems.append(f'Variable {name} is required.')
            continue
        try:
            typed[name] = coerce(spec, value)
        except ValueError as error:
            shown = value if isinstance(value, str) else json.dumps(value, default=str)
            problems.append(f'Variable {name} ({spec.type}): {shown!r} {error}.')
    if problems:
        raise RunVariableError(problems)
    return typed


def check_run(pipeline, schedule_variables: Optional[Dict], run_variables: Optional[Dict],
              require: bool = True) -> Dict:
    """
    Checks a run's variables (the pipeline's, the trigger's, the run's) and returns the
    run's own variables with the declared ones it set typed.
    """
    from mage_ai.shared.hash import merge_dict

    run_variables = dict(run_variables or {})
    types = types_of(pipeline)
    if not types:
        return run_variables
    merged = merge_dict(merge_dict(pipeline.variables or {}, schedule_variables or {}),
                        run_variables)
    typed = check(types, merged, require=require)
    for name in run_variables:
        if name in typed:
            run_variables[name] = typed[name]
    return run_variables


def check_trigger(pipeline, schedule_type, variables: Optional[Dict]) -> Optional[Dict]:
    """
    A trigger's variables, the declared ones typed. A schedule's runs get nothing else, so
    its required variables must be set (here or in the pipeline); API and event triggers
    get the rest from their callers.
    """
    from mage_ai.data_preparation.models.triggers import ScheduleType
    from mage_ai.shared.hash import merge_dict

    types = types_of(pipeline)
    if not types or variables is None:
        return variables
    timed = schedule_type in (None, ScheduleType.TIME)
    typed = check(types, merge_dict(pipeline.variables or {}, variables), require=timed)
    return {name: typed.get(name, value) for name, value in variables.items()}


def json_schema(types: Dict[str, VariableType], defaults: Optional[Dict] = None) -> Dict:
    """The variables as a JSON Schema object (for OpenAPI and the run form)."""
    properties = {}
    for name, spec in types.items():
        properties[name] = _schema(spec)
        if spec.description:
            properties[name]['description'] = spec.description
        if defaults and defaults.get(name) is not None:
            properties[name]['default'] = defaults[name]
    schema = {'type': 'object', 'properties': properties, 'additionalProperties': True}
    required = [name for name, spec in types.items() if spec.required
                and (not defaults or defaults.get(name) is None)]
    if required:
        schema['required'] = required
    return schema


def _schema(spec: VariableType) -> Dict:
    options = spec.options
    if spec.type == 'string':
        out = {'type': 'string'}
        for key, target in (('pattern', 'pattern'), ('min_length', 'minLength'),
                            ('max_length', 'maxLength')):
            if key in options:
                out[target] = options[key]
        return out
    if spec.type in ('integer', 'number'):
        out = {'type': spec.type}
        if 'min' in options:
            out['minimum'] = options['min']
        if 'max' in options:
            out['maximum'] = options['max']
        return out
    if spec.type == 'boolean':
        return {'type': 'boolean'}
    if spec.type == 'date':
        return {'type': 'string', 'format': 'date'}
    if spec.type == 'datetime':
        return {'type': 'string', 'format': 'date-time'}
    if spec.type == 'choice':
        return {'enum': list(options['values'])}
    if spec.type == 'list':
        return {'type': 'array',
                'items': _schema(VariableType(spec.name, options.get('items', 'string')))}
    return {'type': ['object', 'array']}


def openapi(pipeline, schedules: List, server_url: str = '/') -> Dict:
    """
    An OpenAPI 3.1 description of the pipeline's API triggers: one path per trigger, its
    body's variables typed as the pipeline declares them. Tokens are not in it.
    """
    from mage_ai.data_preparation.models.triggers import ScheduleType

    variables = json_schema(types_of(pipeline), pipeline.variables or {})
    run_schema = {
        'type': 'object',
        'properties': {'pipeline_run': {'type': 'object',
                                        'properties': {'variables': variables}}},
    }
    paths = {}
    for schedule in schedules:
        if ScheduleType.API != schedule.schedule_type:
            continue
        trigger_variables = schedule.variables or {}
        body = run_schema
        if trigger_variables:
            body = json.loads(json.dumps(run_schema))
            props = body['properties']['pipeline_run']['properties']['variables']
            props['properties'] = {
                name: {**prop, 'default': trigger_variables[name]}
                if trigger_variables.get(name) is not None else prop
                for name, prop in props['properties'].items()
            }
            if 'required' in props:
                props['required'] = [n for n in props['required']
                                     if trigger_variables.get(n) is None]
                if not props['required']:
                    del props['required']
        paths[f'/api/pipeline_schedules/{schedule.id}/api_trigger'] = {
            'post': {
                'operationId': f'run_{pipeline.uuid}_{schedule.id}',
                'summary': f'Run {pipeline.uuid} ({schedule.name})',
                'description': schedule.description or pipeline.description or '',
                'security': [{'triggerToken': []}],
                'requestBody': {'content': {'application/json': {'schema': body}}},
                'responses': {
                    '200': {
                        'description': (
                            'The run, as {"pipeline_run": {...}}; or why it was refused, as '
                            '{"error": {"code": 400, "message": ...}} for a missing or wrong '
                            'variable (the message names each). The HTTP status is 200 '
                            'either way.'
                        ),
                        'content': {'application/json': {'schema': {
                            'type': 'object',
                            'properties': {
                                'pipeline_run': {'type': 'object'},
                                'error': {'type': 'object', 'properties': {
                                    'code': {'type': 'integer'},
                                    'message': {'type': 'string'},
                                }},
                            },
                        }}},
                    },
                },
            },
        }
    return {
        'openapi': '3.1.0',
        'info': {'title': f'{pipeline.uuid} triggers', 'version': '1'},
        'servers': [{'url': server_url}],
        'paths': paths,
        'components': {'securitySchemes': {'triggerToken': {
            'type': 'http', 'scheme': 'bearer',
            'description': "The API trigger's token, from its trigger page.",
        }}},
    }
