import importlib
from typing import Callable, Dict


def _loader(name: str) -> Callable:
    return lambda: importlib.import_module(f'mage_ai.presenters.pages.loaders.{name}').Loader


# The loaders there are, by the query parameter that names them. A parameter's name went to
# import_module as it came: any other name answered 500, and a name such as `utils` imported
# that module (Linux campaign).
LOADERS: Dict[str, Callable] = {
    'pipelines': _loader('pipelines'),
    'pipeline_schedules': _loader('pipeline_schedules'),
}


async def load_resources(query: Dict) -> Dict:
    mapping = {}

    for query_parameter_name, ids in query.items():
        resource_name = query_parameter_name.replace('[]', '')
        loader = LOADERS.get(resource_name)
        if loader is None:
            continue
        mapping[resource_name] = await loader().load(ids, query)

    return mapping
