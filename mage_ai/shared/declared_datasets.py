"""
The datasets a block says it reads and writes, for its OpenLineage event. A SQL block's tables
are in its query; a file a Python block writes was nowhere, so the lineage stopped there
(F-41):

    from mage_ai.lineage import declare_output

    declare_output('file', '/data/sales.parquet')

Workers and exported services load this module by its path too: standard library only.
"""
import os
import sys
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Dict, Iterator, List, Optional

# One value for the process, whatever name this module was loaded by: a worker reads it by
# path, and the block's code imports it as mage_ai.lineage.
_SHARED = 'mage_declared_datasets'
_current: ContextVar[Optional[Dict[str, List[Dict]]]] = sys.__dict__.setdefault(
    _SHARED, ContextVar(_SHARED, default=None))


def _declare(kind: str, namespace: Any, name: Any) -> None:
    namespace, name = (os.fspath(v) if isinstance(v, os.PathLike) else v
                       for v in (namespace, name))
    for label, value in (('namespace', namespace), ('name', name)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f'The {label} of a dataset must be text, such as "file" and '
                             f'"/data/sales.parquet"; got {value!r}.')
    if namespace == 'file':
        # OpenLineage names a local file by its absolute path.
        name = os.path.abspath(os.path.expanduser(name))
    found = _current.get()
    dataset = dict(namespace=namespace, name=name)
    if found is not None and dataset not in found[kind]:
        found[kind].append(dataset)


def declare_input(namespace: str, name: str) -> None:
    """The block reads this dataset; outside a run it does nothing."""
    _declare('inputs', namespace, name)


def declare_output(namespace: str, name: str) -> None:
    """The block writes this dataset; outside a run it does nothing."""
    _declare('outputs', namespace, name)


def add(datasets: Optional[Dict[str, List[Dict]]]) -> None:
    """What a block declared in its worker, added to those of the block run it belongs to."""
    for kind in ('inputs', 'outputs'):
        for dataset in (datasets or {}).get(kind) or []:
            _declare(kind, dataset['namespace'], dataset['name'])


@contextmanager
def collected() -> Iterator[Dict[str, List[Dict]]]:
    """The datasets declared inside, by `inputs` and `outputs`."""
    found: Dict[str, List[Dict]] = dict(inputs=[], outputs=[])
    token = _current.set(found)
    try:
        yield found
    finally:
        _current.reset(token)
