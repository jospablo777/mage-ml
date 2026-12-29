"""
A block's parameter with the type hint `pl.DataFrame` gets a Polars table, whatever its
upstream block returned: a SQL block's result is a pandas DataFrame, and each Polars block
after one began with pl.from_pandas (F-35). A stream's blocks choose by the hint too.

Hints for pandas change nothing: blocks made from MageML's templates have them and take
Polars tables as well. Workers and exported services import this module: standard library
only until there is a table to convert.
"""
import sys
from inspect import Parameter, signature
from typing import Any, Callable, Dict, List, Optional, Tuple, get_args

_NAMES = {f'{module}.{name}': name for module in ('pl', 'polars')
          for name in ('DataFrame', 'LazyFrame')}


def _polars_hint(annotation: Any) -> Optional[str]:
    """DataFrame or LazyFrame when the annotation is that Polars type, also with None."""
    if isinstance(annotation, str):  # from __future__ import annotations
        parts = [p.strip() for p in annotation.removeprefix('Optional[').rstrip(']').split('|')]
        named = [p for p in parts if p != 'None']
        return _NAMES.get(named[0]) if len(named) == 1 else None
    kinds = [a for a in get_args(annotation) if a is not type(None)] or [annotation]
    if len(kinds) != 1 or not (getattr(kinds[0], '__module__', '') or '').startswith('polars'):
        return None
    name = getattr(kinds[0], '__name__', '')
    return name if name in ('DataFrame', 'LazyFrame') else None


def _to_polars(value: Any, hint: str, name: str) -> Any:
    pandas, pyarrow = sys.modules.get('pandas'), sys.modules.get('pyarrow')
    is_pandas = pandas is not None and type(value) is pandas.DataFrame
    if not is_pandas and not (pyarrow is not None and isinstance(value, pyarrow.Table)):
        return value
    import polars as pl

    try:
        if is_pandas:
            named = any(label is not None for label in value.index.names)
            frame = pl.from_pandas(value, include_index=named)
        else:
            frame = pl.from_arrow(value)
    except Exception as error:
        print(f'{name} is hinted as a Polars {hint}, and arrives as it is: Polars cannot hold '
              f'it ({error}).', file=sys.stderr, flush=True)
        return value
    return frame.lazy() if hint == 'LazyFrame' else frame


def check_names(function: Callable, args: List[Any], kwargs: Optional[Dict[str, Any]]) -> None:
    """
    Refuses a run's variable with the name of a parameter that gets an output. Python said
    "got multiple values for argument", and nothing about where the second one came from.
    """
    if not kwargs:
        return
    try:
        parameters = list(signature(function).parameters.values())
    except (TypeError, ValueError):
        return
    filled = [p for p in parameters
              if p.kind in (Parameter.POSITIONAL_ONLY, Parameter.POSITIONAL_OR_KEYWORD)]
    for parameter in filled[:len(args)]:
        if parameter.kind is Parameter.POSITIONAL_OR_KEYWORD and parameter.name in kwargs:
            raise TypeError(shared_name(function.__name__, parameter.name))


def shared_name(function: str, name: str) -> str:
    return (f'`{name}` is the parameter of {function}() that receives an output, and the run '
            'also has a variable with that name. Rename one of them.')


def as_hinted(function: Callable, args: List[Any], kwargs: Optional[Dict[str, Any]],
              ) -> Tuple[List[Any], Optional[Dict[str, Any]]]:
    """The call's arguments, with the tables hinted as Polars in Polars."""
    try:
        parameters = list(signature(function).parameters.values())
    except (TypeError, ValueError):
        return args, kwargs
    hints = {p.name: _polars_hint(p.annotation) for p in parameters
             if p.annotation is not Parameter.empty}
    if not any(hints.values()):
        return args, kwargs
    converted = list(args)
    positional = [p for p in parameters
                  if p.kind in (Parameter.POSITIONAL_ONLY, Parameter.POSITIONAL_OR_KEYWORD)]
    rest = next((p for p in parameters if p.kind == Parameter.VAR_POSITIONAL), None)
    for index, value in enumerate(converted):
        parameter = positional[index] if index < len(positional) else rest
        if parameter is not None and hints.get(parameter.name):
            converted[index] = _to_polars(value, hints[parameter.name], parameter.name)
    if kwargs:
        kwargs = {name: _to_polars(value, hints[name], name) if hints.get(name) else value
                  for name, value in kwargs.items()}
    return converted, kwargs
