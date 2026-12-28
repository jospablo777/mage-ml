from dataclasses import MISSING, dataclass, field, fields
from typing import Dict, List, Optional

from mage_ai.shared.config import BaseConfig


@dataclass
class RetryConfig(BaseConfig):
    retries: int = 0
    delay: int = 5
    max_delay: int = 60
    exponential_backoff: bool = True
    # Error types and texts that end the attempts (shared/retry.py, never_retry_match).
    never_retry: List[str] = field(default_factory=list)

    def __post_init__(self):
        # A null in a config file means the default; retries=None failed the block
        # with a TypeError instead of running it.
        for setting in fields(self):
            if getattr(self, setting.name) is None:
                default = setting.default
                setattr(self, setting.name,
                        setting.default_factory() if default is MISSING else default)
        self.never_retry = never_retry_entries(self.never_retry)


def never_retry_entries(value) -> List[str]:
    """never_retry as a list of texts: YAML reads 404 as a number, and one entry needs no
    list."""
    entries = value if isinstance(value, (list, tuple)) else [value]
    if any(isinstance(entry, (dict, list, tuple)) for entry in entries):
        raise ValueError(
            'never_retry in retry_config is a list of error types and texts, such as '
            '[FileNotFoundError, 404].'
        )
    texts = [str(entry).strip() for entry in entries if entry is not None]
    return [text for text in texts if text]


def resolve_retry_config(*configs: Optional[Dict]) -> Dict:
    """
    The retry config of a block run: the project's, the pipeline's and the block's,
    in that order. A blank or null value inherits the value before it, as the docs say.
    The pipeline's config was left out and a null replaced the project's value.
    """
    resolved = {}
    for config in configs:
        for key, value in (config or {}).items():
            if value is None or (isinstance(value, str) and not value.strip()):
                continue
            resolved[key] = value
    return resolved


def add_retry(retries: Optional[Dict], seconds: float, wait: float) -> Dict:
    """A block's retries with one more: how many attempts it needed, the seconds of those
    that failed and those of the waits."""
    retries = retries or dict(attempts=1, failed_seconds=0.0, waited_seconds=0.0)
    return dict(
        attempts=retries['attempts'] + 1,
        failed_seconds=round(retries['failed_seconds'] + seconds, 2),
        waited_seconds=round(retries['waited_seconds'] + wait, 2),
    )


def retries_text(block_uuid: str, retries: Dict) -> str:
    """The line about a block that needed more than one attempt. `mage runs show` has the
    same one in the Rust CLI (runs.rs)."""
    return (f'{block_uuid} needed {retries["attempts"]} attempts: '
            f'{retries["failed_seconds"]:.1f} s in failed ones and '
            f'{retries["waited_seconds"]:.1f} s waiting between them.')
