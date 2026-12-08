"""
Models a block returns (MA0 in the plan): the output panel shows the model the way Jupyter
does (scikit-learn's diagram, nested steps included) or a summary, never an error and never
a hidden block, and the block after it receives a model that predicts the same.
"""
import pytest

from integration_tests.workers.test_worker_pipelines import pipeline_of

PRELUDE = '''
import numpy as np
import pandas as pd

def _data():
    rng = np.random.default_rng(7)
    frame = pd.DataFrame({
        'age': rng.integers(18, 80, 200).astype(float),
        'income': rng.normal(50_000, 12_000, 200),
        'city': rng.choice(['north', 'south', 'east'], 200),
    })
    target = (frame['age'] + frame['income'] / 1000 > 95).astype(int)
    return frame, target
'''

MODELS = {
    'sklearn_nested_pipeline': '''
def _model():
    from sklearn.compose import ColumnTransformer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler

    frame, target = _data()
    model = Pipeline([
        ('prepare', ColumnTransformer([
            ('numbers', StandardScaler(), ['age', 'income']),
            ('cities', OneHotEncoder(), ['city']),
        ])),
        ('classify', LogisticRegression(max_iter=500)),
    ])
    return model.fit(frame, target)
''',
    'sklearn_unfitted': '''
def _model():
    from sklearn.ensemble import RandomForestClassifier
    return RandomForestClassifier(n_estimators=5)
''',
    'catboost_classifier': '''
def _model():
    from catboost import CatBoostClassifier

    frame, target = _data()
    model = CatBoostClassifier(iterations=20, depth=3, verbose=False, cat_features=['city'],
                               allow_writing_files=False)
    return model.fit(frame, target)
''',
    'sklearn_models_list': '''
def _model():
    from sklearn.linear_model import LogisticRegression
    from sklearn.tree import DecisionTreeClassifier

    frame, target = _data()
    numbers = frame[['age', 'income']]
    return [LogisticRegression(max_iter=500).fit(numbers, target),
            DecisionTreeClassifier(max_depth=3).fit(numbers, target)]
''',
    'torch_module': '''
def _model():
    import torch

    torch.manual_seed(0)
    return torch.nn.Sequential(
        torch.nn.Linear(2, 8), torch.nn.ReLU(), torch.nn.Linear(8, 1))
''',
    'onnx_model': '''
def _model():
    import onnx
    from onnx import TensorProto, helper

    graph = helper.make_graph(
        [helper.make_node('Add', ['x', 'y'], ['z'])], 'adder',
        [helper.make_tensor_value_info('x', TensorProto.FLOAT, [2]),
         helper.make_tensor_value_info('y', TensorProto.FLOAT, [2])],
        [helper.make_tensor_value_info('z', TensorProto.FLOAT, [2])])
    return helper.make_model(graph)
''',
}

# What the output panel must show for each, beyond "no error".
SHOWN = {
    'sklearn_nested_pipeline': ('text/html', ['prepare', 'numbers', 'cities', 'classify',
                                              'StandardScaler', 'OneHotEncoder',
                                              'LogisticRegression']),
    'sklearn_unfitted': ('text/html', ['RandomForestClassifier']),
    'catboost_classifier': (None, ['CatBoostClassifier']),
    'sklearn_models_list': (None, ['LogisticRegression', 'DecisionTreeClassifier']),
    'torch_module': (None, ['Linear']),
    'onnx_model': (None, []),
}

LIBRARIES = {
    'catboost_classifier': 'catboost',
    'torch_module': 'torch',
    'onnx_model': 'onnx',
}

SAME = '''
@transformer
def same(data, *args, **kwargs):
    return data
'''


def _predictions(name, model):
    import numpy as np

    namespace = {}
    exec(PRELUDE, namespace)
    frame, _ = namespace['_data']()
    if name == 'sklearn_models_list':
        return model.predict(frame[['age', 'income']]).tolist()
    if name in ('sklearn_nested_pipeline', 'catboost_classifier'):
        return np.asarray(model.predict(frame)).tolist()
    if name == 'torch_module':
        import torch

        with torch.no_grad():
            return model(torch.ones(3, 2)).tolist()
    if name == 'onnx_model':
        return model.SerializeToString()
    return repr(model.get_params())


def _built(name):
    namespace = {}
    exec(PRELUDE + MODELS[name], namespace)
    return namespace['_model']()


def _installed(name) -> bool:
    import importlib.util

    library = LIBRARIES.get(name)
    return library is None or importlib.util.find_spec(library) is not None


# CI fails on a skipped test: a model whose library this environment does not have (torch
# comes only with the qdrant extra) is not collected here; catboost and onnx are in the dev
# group, so CI covers them.
@pytest.mark.parametrize('name', [name for name in MODELS if _installed(name)])
def test_a_model_output_is_shown_and_reaches_the_next_block(mage_project, name):
    from mage_ai.data_preparation.variable_manager import get_variable

    load = PRELUDE + MODELS[name] + '''

@data_loader
def load(*args, **kwargs):
    return _model()
'''
    pipeline = pipeline_of(mage_project, [
        ('load', 'data_loader', None, load),
        ('next', 'transformer', None, SAME),
    ])
    try:
        loader, after = (b for b in pipeline.blocks_by_uuid.values())
        if loader.upstream_blocks:
            loader, after = after, loader
        loader.execute_sync(from_notebook=True)
        outputs = loader.get_outputs(sample_count=10)
        assert outputs, name
        text = ' '.join(str(o.get('text_data') or '') for o in outputs)
        assert 'could not be shown' not in text, outputs
        assert 'Traceback' not in text, outputs
        kind, words = SHOWN[name]
        if kind:
            assert outputs[0].get('type') == kind, outputs[0].get('type')
        for word in words:
            assert word in text, (name, word, text[:2000])

        after.execute_sync(from_notebook=True)
        back = get_variable(pipeline.uuid, after.uuid, 'output_0')
        original = _built(name)
        if name == 'sklearn_models_list':
            # A list is many outputs (block-outputs.mdx): the next block's first is the first.
            original = original[0]
        assert _predictions(name, back) == _predictions(name, original), name
    finally:
        pipeline.delete()
