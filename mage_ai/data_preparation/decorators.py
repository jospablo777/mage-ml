"""
The block decorators, for code that imports them:

    from mage_ai.data_preparation.decorators import transformer

MageML gives a block its decorators when it runs it (`run`), and an import in the block's code
takes their place. So each one here hands over to the one MageML gave. Without a run (an
editor, pytest, another program) they return the function as it is.

Workers and exported services import this module too: standard library only.
"""
import sys
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple

# The namespace of the block that is being loaded, and the decorators MageML put in it.
_loading: ContextVar[Optional[Tuple[Dict, Dict]]] = ContextVar('mage_decorators', default=None)
_NAMES: List[str] = []


def run(code: Any, namespace: Dict[str, Any]) -> None:
    """Runs a block's code, source or compiled, with the decorators in its namespace, also when
    the code imports them from this module."""
    with _given(namespace):
        exec(code, namespace)


@contextmanager
def _given(namespace: Dict[str, Any]) -> Iterator[None]:
    decorators = {name: namespace[name] for name in _NAMES if callable(namespace.get(name))}
    token = _loading.set((namespace, decorators))
    try:
        yield
    finally:
        _loading.reset(token)


def _decorator(name: str) -> Callable:
    def decorator(*args, **kwargs):
        namespace, decorators = _loading.get() or (None, {})
        # Not in a module that the block imports: what is decorated there is not the block's.
        if name in decorators and sys._getframe(1).f_globals is namespace:
            return decorators[name](*args, **kwargs)
        if len(args) == 1 and not kwargs and callable(args[0]):
            return args[0]
        # @callback('failure')
        return lambda function: function

    decorator.__name__ = decorator.__qualname__ = name
    _NAMES.append(name)
    return decorator


callback = _decorator('callback')
condition = _decorator('condition')
custom = _decorator('custom')
data_exporter = _decorator('data_exporter')
data_loader = _decorator('data_loader')
extension = _decorator('extension')
sensor = _decorator('sensor')
transformer = _decorator('transformer')
test = _decorator('test')
on_success = _decorator('on_success')
on_failure = _decorator('on_failure')
data_source = _decorator('data_source')
xy = _decorator('xy')
x = _decorator('x')
y = _decorator('y')
configuration = _decorator('configuration')
render = _decorator('render')
columns = _decorator('columns')
data_integration_destination = _decorator('data_integration_destination')
data_integration_source = _decorator('data_integration_source')
data_integration_catalog = _decorator('data_integration_catalog')
data_integration_config = _decorator('data_integration_config')
data_integration_selected_streams = _decorator('data_integration_selected_streams')
data_integration_query = _decorator('data_integration_query')
preprocesser = _decorator('preprocesser')
preprocesser_functions = _decorator('preprocesser_functions')
streaming_source = _decorator('streaming_source')
streaming_sink = _decorator('streaming_sink')


def collect_decorated_objs(decorated_objs):
    """
    Method to collect the decorated objects (function or class)
    """

    def custom_code(obj):
        decorated_objs.append(obj)
        return obj

    return custom_code
