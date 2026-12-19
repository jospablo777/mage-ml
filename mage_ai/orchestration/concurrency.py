from dataclasses import dataclass, fields
from typing import Dict

from mage_ai.settings.server import (
    CONCURRENCY_CONFIG_BLOCK_RUN_LIMIT,
    CONCURRENCY_CONFIG_PIPELINE_RUN_LIMIT,
)
from mage_ai.shared.config import BaseConfig
from mage_ai.shared.hash import extract


class ConcurrencyError(ValueError):
    """A concurrency_config value the scheduler cannot use."""


NUMBER_SETTINGS = ('block_run_limit', 'pipeline_run_limit', 'pipeline_run_limit_all_triggers')


class OnLimitReached:
    WAIT = 'wait'
    SKIP = 'skip'


@dataclass
class ConcurrencyConfig(BaseConfig):
    block_run_limit: int = CONCURRENCY_CONFIG_BLOCK_RUN_LIMIT
    pipeline_run_limit: int = CONCURRENCY_CONFIG_PIPELINE_RUN_LIMIT
    pipeline_run_limit_all_triggers: int = None
    on_pipeline_run_limit_reached: OnLimitReached = OnLimitReached.WAIT

    @classmethod
    def parse_config(cls, config: Dict = None) -> Dict:
        """
        The limits as whole numbers (text of digits too; an empty value is no value) and
        on_pipeline_run_limit_reached as wait or skip. A limit written as text ("2") raised
        TypeError where the scheduler counts runs, outside every try, and ended the pass
        for every pipeline after it (L-268); any other value raises ConcurrencyError.
        """
        config = extract(config or {}, [field.name for field in fields(cls)])
        for name in NUMBER_SETTINGS:
            if name not in config:
                continue
            value = config[name]
            if isinstance(value, str) and value.strip() == '':
                config.pop(name)
            elif isinstance(value, str) and value.strip().isdigit():
                config[name] = int(value.strip())
            elif isinstance(value, float) and value.is_integer() and value >= 0:
                config[name] = int(value)
            elif value is not None and (
                isinstance(value, bool) or not isinstance(value, int) or value < 0
            ):
                raise ConcurrencyError(f'{name} must be a whole number, not {value!r}.')
        reached = config.get('on_pipeline_run_limit_reached')
        if reached is not None:
            word = str(reached).strip().lower()
            if word not in (OnLimitReached.WAIT, OnLimitReached.SKIP):
                raise ConcurrencyError(
                    f'on_pipeline_run_limit_reached must be wait or skip, not {reached!r}.')
            config['on_pipeline_run_limit_reached'] = word
        return config
