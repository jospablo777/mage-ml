"""
Polars LazyFrames that are a Parquet file as it is, and nothing else: a stored output a block
received, or the table a Rust block wrote. Storing one links the file instead of reading the
whole table and writing it again:

- a block that returned its input unchanged wrote a copy of the table (F-05);
- a Rust block's table went from its Arrow file into Python's memory, and from there into a
  Parquet file: 23 GB of memory for a table of 0.3 GB (F-24).

The path is an attribute of that one LazyFrame object. A query built on it is another object,
without the attribute, so a frame that has it was not changed.
"""
import contextvars
import os
import shutil
import weakref
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Optional

from mage_ai.shared import stopping
from mage_ai.shared.loaded import lazy_module

pl = lazy_module('polars')

_ATTRIBUTE = '_mage_table_file'


@dataclass(frozen=True)
class TableFile:
    path: str
    # The table is a DataFrame to the blocks that read it, not a LazyFrame.
    eager: bool = False


def scan(path: str, eager: bool = False):
    """The file as a LazyFrame that is stored as this file."""
    frame = pl.scan_parquet(path)
    setattr(frame, _ATTRIBUTE, TableFile(path, eager))
    return frame


def file_of(value: Any) -> Optional[TableFile]:
    """The local file a value is, or None."""
    found = getattr(value, '__dict__', {}).get(_ATTRIBUTE)
    return found if found is not None and os.path.isfile(found.path) else None


def is_eager(value: Any) -> bool:
    found: Dict = getattr(value, '__dict__', {})
    return bool(getattr(found.get(_ATTRIBUTE), 'eager', False))


# Set by a run that stores a block's output and reads it from storage afterwards, so it can
# take a table as its file. Other callers of a block get DataFrames.
_as_files: contextvars.ContextVar[bool] = contextvars.ContextVar(
    'mage_outputs_as_files', default=False,
)


@contextmanager
def outputs_as_files(wanted: bool = True) -> Iterator[None]:
    token = _as_files.set(wanted)
    try:
        yield
    finally:
        _as_files.reset(token)


def wanted(block) -> bool:
    """Whether the run takes this block's tables as files."""
    from mage_ai.data_preparation.models.block.dynamic.utils import (
        is_dynamic_block,
        is_dynamic_block_child,
    )
    from mage_ai.data_preparation.models.utils import infer_variable_type

    if not _as_files.get() or block.pipeline is None:
        return False
    if is_dynamic_block(block) or is_dynamic_block_child(block):
        return False
    # With the feature flag `polars` a data manager writes the tables, from memory.
    kind, _ = infer_variable_type(pl.LazyFrame(), repo_path=block.repo_path)
    return kind is None


def keep_folder(folder: str, outputs: List[Any]) -> bool:
    """
    Removes the temporary folder when no output reads a file in it any more; returns
    whether one does now.
    """
    inside = os.path.join(folder, '')
    frames = [o for o in outputs or [] if (file_of(o) or TableFile('')).path.startswith(inside)]
    if not frames:
        return False
    left = {id(frame) for frame in frames}

    def gone(key: int) -> None:
        left.discard(key)
        if not left:
            stopping.drop_folder(folder)

    for frame in frames:
        weakref.finalize(frame, gone, id(frame))
    return True


def link(source: str, target: str) -> None:
    """
    Makes target the same file as source: a hard link, or a copy where the file system has
    none or the two are on different disks. Outputs are written to new files that take the
    place of the old ones (Variable.__staged_write), never into an existing file, so a later
    run of either block leaves the other's output as it is.
    """
    try:
        os.link(source, target)
    except OSError:
        shutil.copyfile(source, target)
