"""
What the rest shares: a compilation and its units, and how blocks are read for one.
"""
import threading
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional

# Seconds a save waits for more saves before compiling, so typing does not compile.
DEBOUNCE_SECONDS = 3.0

# Block types that do not run in a production run, or that compile on their own (dbt).
SKIPPED_TYPES = frozenset((
    'chart', 'dbt', 'global_data_product', 'group', 'markdown', 'pipeline', 'scratchpad',
))
# Python block types that need a function with their decorator.
DECORATED_TYPES = frozenset((
    'conditional', 'custom', 'data_exporter', 'data_loader', 'sensor', 'transformer',
))
DONE_STATES = ('cached', 'checked', 'compiled', 'failed')
COMPILED_LANGUAGES = ('python', 'r', 'rust')


class CompileError(Exception):
    """What a unit found wrong, one block per paragraph."""


@dataclass
class Unit:
    kind: str  # python_check, r_check, rust_chain, rust_block, r_environment, column_check
    label: str
    language: str
    block_uuids: List[str]
    state: str = 'pending'  # pending, compiling, checked, compiled, cached, failed
    seconds: float = 0.0
    error: Optional[str] = None
    # What may fail at run time without being certain to, such as a block without its
    # decorated function.
    warnings: List[str] = field(default_factory=list)


@dataclass
class Compilation:
    pipeline_uuid: str
    repo_path: str
    units: List[Unit]
    summary: Dict
    automatic: bool = False
    state: str = 'running'  # running, completed, failed, nothing
    last_compiled: Optional[Dict] = None
    started_at: float = field(default_factory=time.time)
    finished_at: Optional[float] = None
    # The code it compiles (fingerprint at the start), and whether a save came while it ran.
    fingerprint: Optional[str] = None
    rerun: bool = False

    def to_dict(self) -> Dict:
        done = sum(1 for u in self.units if u.state in DONE_STATES)
        current = next((u for u in self.units if u.state == 'compiling'), None)
        return dict(
            id=self.pipeline_uuid,
            pipeline_uuid=self.pipeline_uuid,
            state=self.state,
            automatic=self.automatic,
            started_at=self.started_at,
            finished_at=self.finished_at,
            total=len(self.units),
            done=done,
            current=current.label if current else None,
            units=[dict(u.__dict__) for u in self.units],
            summary=self.summary,
            last_compiled=self.last_compiled,
        )


_lock = threading.Lock()
_compilations: Dict[str, Compilation] = {}
_timers: Dict[str, threading.Timer] = {}


def _code(block) -> str:
    try:
        with open(block.file_path, encoding='utf-8') as file:
            return file.read()
    except (OSError, TypeError):
        return block.content or ''


def _rust_tests(block) -> bool:
    """Whether the block has tests that need its whole table."""
    from mage_ai.data_preparation.models.block.rust import source as block_source

    try:
        return bool(block_source.analyze(_code(block), block.type).table_tests)
    except Exception:
        return False


def _profile(block) -> str:
    return (block.configuration or {}).get('data_provider_profile') or 'default'


def _language(block) -> str:
    return str(getattr(block.language, 'value', block.language) or '')


def _block_type(block) -> str:
    return str(getattr(block.type, 'value', block.type) or '')


def code_blocks(pipeline, languages=('python', 'r', 'rust', 'sql')) -> List:
    """The blocks a production run executes, in pipeline order."""
    return [
        b for b in (pipeline.blocks_by_uuid or {}).values()
        if _block_type(b) not in SKIPPED_TYPES and _language(b) in languages
    ]


def compiled_blocks(pipeline) -> List:
    """The blocks compiling checks or builds: Python, R and Rust."""
    return code_blocks(pipeline, COMPILED_LANGUAGES)


def _plural(count: int, word: str) -> str:
    return f'{count} {word}' if count == 1 else f'{count} {word}s'


def units_for(pipeline) -> List[Unit]:
    """What compiling the pipeline checks and builds, in the order it runs them."""
    from mage_ai.data_preparation.models.constants import BlockLanguage
    from mage_ai.orchestration import planning

    blocks = compiled_blocks(pipeline)
    units = []
    for language, name in (('python', 'Python'), ('r', 'R')):
        uuids = [b.uuid for b in blocks if _language(b) == language]
        if uuids:
            units.append(Unit(f'{language}_check',
                              f'Check {_plural(len(uuids), f"{name} block")}', language, uuids))

    plan = planning.plan_pipeline(pipeline)
    for group in plan.groups:
        for uuid in group:
            block = pipeline.get_block(uuid)
            if block is None or block.language != BlockLanguage.RUST:
                continue
            segment = plan.segment_of(uuid)
            if segment is None:
                units.append(Unit('rust_block', uuid, 'rust', [uuid]))
            elif segment['blocks'][0] == uuid:
                uuids = list(segment['blocks'])
                units.append(Unit('rust_chain', ' → '.join(uuids), 'rust', uuids))
    # One check per R environment the blocks use (ADR-0040).
    by_environment: Dict[str, List[str]] = {}
    for block in blocks:
        if _language(block) == 'r':
            by_environment.setdefault(_environment_of(block), []).append(block.uuid)
    for environment, uuids in sorted(by_environment.items()):
        label = 'R environment and packages' if environment == 'default' \
            else f'R environment {environment} and packages'
        units.append(Unit('r_environment', label, 'r', uuids))
    return units


def _environment_of(block) -> str:
    """The R or Rust environment a block selects; a name that is not one is reported by
    the unit that uses it."""
    from mage_ai.data_preparation import block_environments

    try:
        return block_environments.selection(block)
    except block_environments.EnvironmentNameError:
        return str((block.configuration or {}).get(
            block_environments.BLOCK_KEYS.get(_language(block), ''), 'default'))


def _unit_environment(pipeline, unit: 'Unit') -> Optional[str]:
    from mage_ai.data_preparation import block_environments

    if not unit.block_uuids:
        return None
    return block_environments.selection(pipeline.get_block(unit.block_uuids[0]))
