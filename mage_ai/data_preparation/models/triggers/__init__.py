import copy
import logging
import os
import time
import traceback
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Dict, List, Optional

import yaml

from mage_ai.data_preparation.models.constants import PIPELINES_FOLDER
from mage_ai.settings.repo import get_repo_path
from mage_ai.shared import yaml_edit
from mage_ai.shared.config import BaseConfig
from mage_ai.shared.constants import VALID_ENVS
from mage_ai.shared.croniter import croniter
from mage_ai.shared.enum import StrEnum
from mage_ai.shared.hash import index_by
from mage_ai.shared.io import safe_write
from mage_ai.shared.yaml import load_yaml

TRIGGER_FILE_NAME = 'triggers.yaml'

logger = logging.getLogger(__name__)


class ScheduleStatus(StrEnum):
    ACTIVE = 'active'
    INACTIVE = 'inactive'


class ScheduleType(StrEnum):
    API = 'api'
    EVENT = 'event'
    TIME = 'time'
    # Starts a run when a run of another pipeline ends (orchestration/after_runs.py).
    AFTER_RUN = 'after_run'


SCHEDULE_TYPE_TO_LABEL = {
    ScheduleType.API: 'API',
    ScheduleType.AFTER_RUN: 'After a run',
    ScheduleType.EVENT: 'Event',
    ScheduleType.TIME: 'Schedule',
}


class ScheduleInterval(StrEnum):
    ONCE = '@once'
    HOURLY = '@hourly'
    DAILY = '@daily'
    WEEKLY = '@weekly'
    MONTHLY = '@monthly'
    ALWAYS_ON = '@always_on'


# SettingsConfig's true/false settings.
FLAG_SETTINGS = ('skip_if_previous_running', 'allow_blocks_to_fail',
                 'create_initial_pipeline_run', 'landing_time_enabled')
# The statuses a run that exceeds its trigger's timeout may get.
TIMEOUT_STATUSES = ('failed', 'cancelled')


class SettingError(ValueError):
    """A trigger setting's value the scheduler cannot use."""


def whole_number(value, name: str, unit: str = ''):
    """A setting's whole number: text of digits too; '' (a cleared field) is no value."""
    if isinstance(value, str):
        value = value.strip()
        if value == '':
            return None
        if value.isdigit():
            return int(value)
    elif isinstance(value, float) and value.is_integer() and value >= 0:
        return int(value)
    elif isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    raise SettingError(f'The {name} setting must be a whole number{unit}, not {value!r}.')


@dataclass
class SettingsConfig(BaseConfig):
    skip_if_previous_running: bool = False
    allow_blocks_to_fail: bool = False
    create_initial_pipeline_run: bool = False
    landing_time_enabled: bool = False
    pipeline_run_limit: int = None
    timeout: int = None  # in seconds
    timeout_status: str = None
    # After-run triggers: the pipeline whose runs start this one, and which endings do.
    after_pipeline: str = None
    after_status: str = None

    @classmethod
    def parse_config(cls, config: Dict = None) -> Dict:
        """
        The true/false settings as booleans (L-245): a quoted "false" in triggers.yaml was
        kept as text and read as true, so the trigger skipped runs while one was running or
        let runs go on past failed blocks. A value that is neither raises FlagError.
        """
        from mage_ai.shared.flags import flag

        config = dict(config or {})
        # The editor's mark of a trigger with an invalid cron, not a setting.
        config.pop('invalid_schedule_interval', None)
        for name in FLAG_SETTINGS:
            if name in config:
                config[name] = flag(config[name], False, f'The {name} setting')
        # A timeout of '10m' failed int() where the scheduler checks it, and the error was
        # swallowed: the run never timed out (L-257). A timeout_status that is not a run
        # status failed the run's update when it timed out (L-259).
        for name, unit in (('timeout', ' of seconds'), ('pipeline_run_limit', '')):
            if config.get(name) is not None:
                config[name] = whole_number(config[name], name, unit)
        status = config.get('timeout_status')
        if isinstance(status, str) and status.strip() == '':
            config['timeout_status'] = None
        elif status is not None:
            if str(status).strip().lower() not in TIMEOUT_STATUSES:
                raise SettingError(
                    f'The timeout_status setting must be {" or ".join(TIMEOUT_STATUSES)}, '
                    f'not {status!r}.')
            config['timeout_status'] = str(status).strip().lower()
        return config


@dataclass
class Trigger(BaseConfig):
    name: str
    pipeline_uuid: str
    schedule_type: ScheduleType
    # API and after-run triggers have no interval, and need no start time.
    start_time: datetime = None
    schedule_interval: str = None
    status: ScheduleStatus = ScheduleStatus.INACTIVE
    last_enabled_at: datetime = None
    variables: Dict = field(default_factory=dict)
    sla: int = None  # in seconds
    settings: Dict = field(default_factory=dict)
    envs: List = field(default_factory=list)
    repo_path: str = None
    description: Optional[str] = None
    token: Optional[str] = None

    def __post_init__(self):
        if self.schedule_type and type(self.schedule_type) is str:
            self.schedule_type = ScheduleType(self.schedule_type)
        if self.status and type(self.status) is str:
            self.status = ScheduleStatus(self.status)
        if any(env not in VALID_ENVS for env in self.envs):
            raise Exception(
                f'Please provide valid env values inside {list(VALID_ENVS)}.'
            )

    @property
    def has_valid_schedule_interval(self) -> bool:
        # Check if trigger has valid cron expression
        if (
            self.schedule_interval is not None
            and self.schedule_type == ScheduleType.TIME
            and self.schedule_interval not in [e.value for e in ScheduleInterval]
            and not croniter.is_valid(self.schedule_interval)
        ):
            return False

        return True

    def to_dict(self) -> Dict:
        return dict(
            envs=self.envs,
            last_enabled_at=self.last_enabled_at,
            name=self.name,
            pipeline_uuid=self.pipeline_uuid,
            schedule_interval=self.schedule_interval,
            schedule_type=self.schedule_type.value
            if self.schedule_type
            else self.schedule_type,
            settings=self.settings,
            sla=self.sla,
            description=self.description,
            token=self.token,
            start_time=self.start_time,
            status=self.status.value if self.status else self.status,
            variables=self.variables,
        )


class TriggerError(ValueError):
    """A trigger the scheduler cannot run as written, named with its pipeline."""


def check_trigger(trigger: Trigger) -> Trigger:
    """
    Raises TriggerError, naming the trigger and the value, for what the database or the
    scheduler would refuse: one such trigger failed the sync of every pipeline's triggers
    (L-249). sla as text of digits becomes a number, start_time as ISO text or a date a
    date and time.
    """
    def refuse(problem: str):
        raise TriggerError(
            f'Trigger {trigger.name!r} of pipeline {trigger.pipeline_uuid!r}: {problem}')

    if (
        trigger.schedule_type == ScheduleType.TIME
        and trigger.schedule_interval
        and trigger.schedule_interval not in [e.value for e in ScheduleInterval]
        and not croniter.is_valid(trigger.schedule_interval)
    ):
        refuse(f'schedule_interval {trigger.schedule_interval!r} is not a cron expression '
               f'(five fields, such as "0 6 * * *") or one of '
               f'{", ".join(e.value for e in ScheduleInterval)}.')
    start_time = trigger.start_time
    if isinstance(start_time, str):
        try:
            start_time = datetime.fromisoformat(start_time.strip().replace('Z', '+00:00'))
        except ValueError:
            pass
    elif isinstance(start_time, date) and not isinstance(start_time, datetime):
        start_time = datetime(start_time.year, start_time.month, start_time.day)
    if start_time is not None and not isinstance(start_time, datetime):
        refuse(f'start_time {trigger.start_time!r} is not a date and time, such as '
               '2026-01-01 06:00:00.')
    trigger.start_time = start_time
    sla = trigger.sla
    if isinstance(sla, str) and sla.strip().isdigit():
        sla = int(sla.strip())
    if sla is not None and (isinstance(sla, bool) or not isinstance(sla, int) or sla < 0):
        refuse(f'sla {trigger.sla!r} must be a number of seconds.')
    trigger.sla = sla
    if trigger.variables is not None and not isinstance(trigger.variables, dict):
        refuse(f'variables must be a mapping of names to values, not {trigger.variables!r}.')
    if trigger.settings is not None and not isinstance(trigger.settings, dict):
        refuse(f'settings must be a mapping of names to values, not {trigger.settings!r}.')
    try:
        SettingsConfig.load(config=trigger.settings or {})
    except TypeError as error:
        known = ', '.join(SettingsConfig.__annotations__)
        refuse(f'settings: {error}. Known settings: {known}.')
    except ValueError as error:
        refuse(str(error))
    return trigger


"""
Cache the triggers config by pipeline uuid
  Key: trigger_file_path
  Value: {"updated_at": xxx, "triggers": []}
"""
triggers_cache = dict()
# How old triggers.yaml must be before its mtime and size identify its content.
CACHE_SETTLE_NS = 2_000_000_000


def get_triggers_file_path(
    pipeline_uuid: str,
    repo_path: str = None
) -> str:
    pipeline_path = os.path.join(repo_path or get_repo_path(), PIPELINES_FOLDER, pipeline_uuid)
    trigger_file_path = os.path.join(pipeline_path, TRIGGER_FILE_NAME)
    return trigger_file_path


def load_triggers_file_content(
    pipeline_uuid: str,
    repo_path: str = None,
) -> str:
    content = None

    trigger_file_path = get_triggers_file_path(pipeline_uuid, repo_path=repo_path)
    if os.path.exists(trigger_file_path):
        with open(trigger_file_path, encoding='utf-8') as fp:
            content = fp.read()

    return content


def load_triggers_file_data(pipeline_uuid: str) -> Dict:
    data = {}

    content = load_triggers_file_content(pipeline_uuid)
    if content:
        data = yaml.safe_load(content) or {}

    return data


def get_triggers_by_pipeline_with_cache(
    pipeline_uuid: str,
    repo_path: str = None,
):
    """
    Retrieve triggers for a given pipeline, utilizing a cache to avoid unnecessary file reads.

    This function checks if the trigger file for the specified pipeline has been modified since
    the last time it was cached. If the file has not been modified, the cached triggers are
    returned. If the file has been modified or is not in the cache, it reads the file, updates
    the cache, and returns the triggers.

    Args:
        pipeline_uuid (str): The unique identifier of the pipeline.
        repo_path (str, optional): The path to the repository containing the pipeline. Defaults to
            None.

    Returns:
        tuple: A tuple containing:
            - triggers (list): A list of triggers for the specified pipeline.
            - from_cache (bool): A boolean indicating whether the triggers were retrieved from the
                cache.

    Raises:
        Exception: If there is an error loading the triggers file or parsing the triggers
            configuration.
    """
    trigger_file_path = get_triggers_file_path(
        pipeline_uuid,
        repo_path=repo_path,
    )

    try:
        stat = os.stat(trigger_file_path)
    except FileNotFoundError:
        return [], False
    trigger_file_updated_at = datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc)
    signature = (stat.st_mtime_ns, stat.st_size)

    cached = triggers_cache.get(trigger_file_path)
    # A file written within the file system's timestamp granularity of an earlier write
    # keeps its mtime, so a signature is trusted only once the file is older than that.
    if cached and cached.get('stable') and cached.get('signature') == signature:
        return cached['triggers'], True

    try:
        content = load_triggers_file_content(
            pipeline_uuid,
            repo_path=repo_path,
        )
        problems = []
        triggers = load_trigger_configs(
            content,
            pipeline_uuid=pipeline_uuid,
            repo_path=repo_path,
            problems=problems,
        )
        # Update the cache with the new triggers and their update time
        triggers_cache[trigger_file_path] = {
            'updated_at': trigger_file_updated_at,
            'problems': problems,
            'triggers': triggers,
            'signature': signature,
            'stable': time.time_ns() - stat.st_mtime_ns > CACHE_SETTLE_NS,
        }
    except Exception as error:
        traceback.print_exc()
        triggers = []
        # Kept like a read, so a file that cannot be read is reported once per change, not
        # on every pass; the sync leaves its triggers paused (L-255).
        triggers_cache[trigger_file_path] = {
            'error': str(error) or error.__class__.__name__,
            'problems': [],
            'signature': signature,
            'stable': time.time_ns() - stat.st_mtime_ns > CACHE_SETTLE_NS,
            'triggers': triggers,
            'updated_at': trigger_file_updated_at,
        }

    return triggers, False


def trigger_file_error(pipeline_uuid: str, repo_path: str = None) -> Optional[str]:
    """Why the pipeline's triggers.yaml, as last read, could not be read at all."""
    path = get_triggers_file_path(pipeline_uuid, repo_path=repo_path)
    return (triggers_cache.get(path) or {}).get('error')


def get_triggers_by_pipeline(
    pipeline_uuid: str,
    repo_path: str = None,
) -> List[Trigger]:
    # For backward compatibility
    triggers, _ = get_triggers_by_pipeline_with_cache(pipeline_uuid, repo_path=repo_path)
    return triggers


def get_trigger_configs_by_name(pipeline_uuid: str) -> Dict:
    yaml_config = load_triggers_file_data(pipeline_uuid)
    trigger_configs = yaml_config.get('triggers') or {}
    trigger_configs_by_name = index_by(
        lambda config: config.get('name'),
        trigger_configs,
    )

    return trigger_configs_by_name


def build_triggers(
    trigger_configs: Dict,
    pipeline_uuid: str = None,
    raise_exception: bool = False,
    repo_path: str = None,
    problems: List = None,
) -> List[Trigger]:
    """problems, when given, gets (name, message) for each entry that cannot be read."""
    triggers = []
    for trigger_config in trigger_configs:
        if pipeline_uuid:
            trigger_config['pipeline_uuid'] = pipeline_uuid
        try:
            trigger = Trigger.load(config=trigger_config)
            if trigger.repo_path is None:
                trigger.repo_path = repo_path
            if raise_exception:
                # A file saved in the editor: refused as the scheduler would refuse it.
                check_trigger(copy.copy(trigger))

            # Add flag to settings so frontend can detect triggers with invalid cron expressions
            if not trigger.has_valid_schedule_interval:
                if not trigger.settings:
                    trigger.settings = dict()
                trigger.settings['invalid_schedule_interval'] = True

            if raise_exception:
                # Two entries of one name for the same environment (L-252).
                for other in triggers:
                    if other.name == trigger.name and (
                        not other.envs or not trigger.envs
                        or set(other.envs) & set(trigger.envs)
                    ):
                        raise TriggerError(
                            f'Trigger {trigger.name!r} of pipeline {pipeline_uuid!r} is '
                            'defined twice for the same environment.')
            triggers.append(trigger)
        except Exception as e:
            if raise_exception:
                raise Exception(
                    f'Failed to parse trigger config {trigger_config}. {str(e)}'
                ) from e
            else:
                print(f'Failed to parse trigger config for pipeline {pipeline_uuid}')
                traceback.print_exc()
                if problems is not None:
                    name = trigger_config.get('name') if isinstance(trigger_config, dict) \
                        else None
                    reason = str(e).rstrip()
                    if not reason.endswith('.'):
                        reason += '.'
                    problems.append((name, f'Trigger {name!r} of pipeline {pipeline_uuid!r} '
                                           f'cannot be read: {reason}'))
    return triggers


def load_trigger_configs(
    content: str,
    pipeline_uuid: str = None,
    repo_path: str = None,
    raise_exception: bool = False,
    user=None,
    problems: List = None,
) -> List[Trigger]:
    yaml_config = load_yaml(content) or {}
    trigger_configs = yaml_config.get('triggers') or {}

    return build_triggers(
        trigger_configs,
        pipeline_uuid,
        raise_exception,
        repo_path=repo_path or get_repo_path(),
        problems=problems,
    )


def trigger_file_problems(pipeline_uuid: str, repo_path: str = None) -> List:
    """(name, message) of each entry of the pipeline's triggers.yaml, as last read, that
    could not be read as a trigger."""
    path = get_triggers_file_path(pipeline_uuid, repo_path=repo_path)
    return list((triggers_cache.get(path) or {}).get('problems') or [])


# What MageML keeps about a trigger, not what a person decides: it lives in the database, and
# a file has it only when a person or an earlier version wrote it there.
STATE = ('last_enabled_at', 'token')
# Fixed by the folder the file is in.
IMPLIED = ('pipeline_uuid',)


def _comparable(value):
    """A date and time in UTC, a name of an enum as text: as the file and the database may
    differ in how they hold the same value."""
    if isinstance(value, datetime):
        value = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    return value.value if isinstance(value, StrEnum) else value


def _update_entry(entry: Dict, trigger: Trigger, pipeline_uuid: str) -> None:
    """The trigger's values in the entry of the file, and nothing else in it: a value that is
    the same keeps how it is written, and one that is empty is not added."""
    try:
        current = check_trigger(Trigger.load(config=dict(
            copy.deepcopy(entry), pipeline_uuid=pipeline_uuid))).to_dict()
    except Exception:
        current = entry
    for key, value in trigger.to_dict().items():
        value = _comparable(value)
        if key in entry and _comparable(current.get(key)) == value:
            continue
        if key not in entry and (key in (*STATE, *IMPLIED) or value in (None, '', [], {})):
            continue
        if value is None:
            del entry[key]
        else:
            entry[key] = value.replace(tzinfo=None) if isinstance(value, datetime) else value


def _new_entry(trigger: Trigger) -> Dict:
    values = trigger.to_dict()
    order = ('name', 'description', 'schedule_type', 'schedule_interval', 'start_time', 'status',
             'settings', 'variables', 'sla', 'envs')
    return {key: values[key] for key in order if values[key] not in (None, '', [], {})}


def _change_triggers_file(pipeline_uuid: str, change) -> List[Dict]:
    """Applies change to the list of entries of the pipeline's triggers.yaml and writes the
    lines that differ: the comments and the order of the file are a person's (F-38)."""
    content = load_triggers_file_content(pipeline_uuid) or ''
    data = yaml.safe_load(content)
    if not isinstance(data, dict):
        data = {}
    data['triggers'] = list(data.get('triggers') or [])
    change(data['triggers'])
    rewritten = yaml_edit.rewrite(content, data)
    if rewritten != content:
        safe_write(get_triggers_file_path(pipeline_uuid), rewritten)
    return data['triggers']


def add_or_update_trigger_for_pipeline_and_persist(
    trigger: Trigger,
    pipeline_uuid: str,
    update_only_if_exists: bool = False,
    old_trigger_name: str = None,
) -> Dict:
    """
    Writes the trigger into its entry of the pipeline's triggers.yaml, and leaves the other
    entries as they are. A name the file has more than once is not written: which entry is
    meant is not known (L-273).
    """
    trigger_name = trigger.name if old_trigger_name is None else old_trigger_name
    configs = load_triggers_file_data(pipeline_uuid)
    configs = (configs.get('triggers') if isinstance(configs, dict) else None) or []
    matches = [index for index, config in enumerate(configs)
               if isinstance(config, dict) and config.get('name') == trigger_name]
    if len(matches) > 1:
        raise TriggerError(
            f'Trigger {trigger_name!r} of pipeline {pipeline_uuid!r} is defined '
            f'{len(matches)} times in triggers.yaml: it is not written there.')
    if not matches and update_only_if_exists:
        return None

    def change(entries):
        if matches:
            # The Trigger class has an "envs" attribute that the PipelineSchedule class does
            # not have: an existing entry keeps its envs.
            trigger.envs = entries[matches[0]].get('envs') or []
            _update_entry(entries[matches[0]], trigger, pipeline_uuid)
        else:
            entries.append(_new_entry(trigger))

    return index_by(lambda config: config.get('name'), _change_triggers_file(pipeline_uuid, change))


def update_trigger_statuses(statuses: Dict[str, str], pipeline_uuid: str) -> None:
    """The status of triggers in the pipeline's triggers.yaml, by name."""
    def change(entries):
        for entry in entries:
            if isinstance(entry, dict) and entry.get('name') in statuses:
                entry['status'] = str(_comparable(statuses[entry['name']]))

    if load_triggers_file_content(pipeline_uuid):
        _change_triggers_file(pipeline_uuid, change)


def remove_trigger(
    name: str,
    pipeline_uuid: str,
) -> Dict:
    removed = []

    def change(entries):
        for entry in [e for e in entries if isinstance(e, dict) and e.get('name') == name]:
            entries.remove(entry)
            removed.append(entry)

    if load_triggers_file_content(pipeline_uuid):
        _change_triggers_file(pipeline_uuid, change)
    return removed[-1] if removed else None
