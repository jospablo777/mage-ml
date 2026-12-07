"""
Type checks against data libraries (pandas, Polars, NumPy) that do not import them.

A value can be a pandas DataFrame only once pandas is loaded, so these look the library up
in sys.modules: modules on the scheduler's and the CLI's import paths use them instead of
importing pandas, Polars and NumPy at the top, which cost those processes about 115 MB.
"""
import sys
from typing import Any


def loaded(name: str):
    """The module if it is imported already, else None."""
    return sys.modules.get(name)


def is_pandas_frame(value: Any, exact: bool = False) -> bool:
    pd = sys.modules.get('pandas')
    if pd is None:
        return False
    return type(value) is pd.DataFrame if exact else isinstance(value, pd.DataFrame)


def is_pandas_series(value: Any) -> bool:
    pd = sys.modules.get('pandas')
    return pd is not None and isinstance(value, pd.Series)


def is_polars_frame(value: Any) -> bool:
    pl = sys.modules.get('polars')
    return pl is not None and isinstance(value, pl.DataFrame)


def is_polars_series(value: Any) -> bool:
    pl = sys.modules.get('polars')
    return pl is not None and isinstance(value, pl.Series)


def is_numpy_array(value: Any) -> bool:
    np = sys.modules.get('numpy')
    return np is not None and isinstance(value, np.ndarray)


class _LazyModule:
    """A module imported on first attribute access, kept out of sys.modules until then."""

    __slots__ = ('_name',)

    def __init__(self, name: str):
        self._name = name

    def _module(self):
        import importlib

        return importlib.import_module(object.__getattribute__(self, '_name'))

    def __getattr__(self, attribute: str):
        return getattr(self._module(), attribute)

    # Writes go to the module, as they did when the name was the module (mock.patch.object).
    def __setattr__(self, attribute: str, value) -> None:
        if attribute == '_name':
            object.__setattr__(self, attribute, value)
        else:
            setattr(self._module(), attribute, value)

    def __delattr__(self, attribute: str) -> None:
        delattr(self._module(), attribute)

    def __repr__(self) -> str:
        return f'<lazy module {self._name}>'


def lazy_module(name: str):
    """
    `pd = lazy_module('pandas')` in place of `import pandas as pd`: pandas is imported when
    `pd.<name>` is first used. With `from __future__ import annotations`, annotations do not
    use it.
    """
    return sys.modules.get(name) or _LazyModule(name)


def is_csr_matrix(value: Any) -> bool:
    sparse = sys.modules.get('scipy.sparse')
    return sparse is not None and isinstance(value, sparse.csr_matrix)
