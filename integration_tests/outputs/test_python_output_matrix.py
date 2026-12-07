"""
Every hard value a Python block can return (values.py), through every path its output takes:
the editor's run, the preview, CSV download, the block after it, that block's preview, and a
scheduled run. Then what the block after it received, against the value built here
(docs/guides/blocks/block-outputs.mdx says what each kind becomes). Q0/Q1 in the plan; I-973
and I-974 to I-980 were found this way.
"""
import pytest

from integration_tests.outputs.values import PRELUDE, VALUES
from integration_tests.workers.test_worker_pipelines import pipeline_of

SAME = '''
@transformer
def same(data, *args, **kwargs):
    return data
'''

# What the next block receives instead of the value, by the documented rules.
DOCUMENTED = {
    'list_of_dicts': lambda original, back: back == original[0],  # a list is many outputs
    'generator': lambda original, back: back == 'builtins.generator',
    'none': lambda original, back: back == {},
    'polars_lazy': lambda original, back: back.collect().equals(original.collect()),
    'no_columns': lambda original, back: list(back.columns) == [],  # rows are not kept
}
# Values whose instances differ each time they are built (random, or no __eq__): their
# type is checked.
TYPE_ONLY = {'uuid', 'custom_object'}


def built(name):
    namespace = {}
    exec(PRELUDE, namespace)
    return eval(VALUES[name], namespace)


def same_value(original, back) -> bool:
    import numpy as np
    import pandas as pd
    import polars as pl

    if type(original) is not type(back):
        return False
    if isinstance(original, pd.DataFrame):
        pd.testing.assert_frame_equal(original, back)
        return True
    if isinstance(original, pd.Series):
        pd.testing.assert_series_equal(original, back)
        return True
    if isinstance(original, pl.DataFrame):
        return original.equals(back)
    if isinstance(original, np.ndarray):
        return original.dtype == back.dtype and np.array_equal(original, back)
    return original == back


@pytest.mark.parametrize('name', list(VALUES))
def test_an_output_takes_every_path_and_arrives_as_returned(mage_project, name):
    from mage_ai.data_preparation.models.variables.constants import VariableType
    from mage_ai.data_preparation.variable_manager import get_variable
    from mage_ai.orchestration import fusion, fusion_verify
    from mage_ai.orchestration.db.models.schedules import PipelineRun
    from mage_ai.shared.dates import utc_now

    load = PRELUDE + f'''

@data_loader
def load(*args, **kwargs):
    return {VALUES[name]}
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
        for output in loader.get_outputs(sample_count=10):
            assert 'could not be shown' not in str(output.get('text_data') or ''), output
        loader.get_outputs(csv_lines_only=True, sample=False,
                           variable_type=VariableType.DATAFRAME)
        after.execute_sync(from_notebook=True)
        after.get_outputs(sample_count=10)

        back = get_variable(pipeline.uuid, after.uuid, 'output_0')
        original = built(name)
        if name in DOCUMENTED:
            assert DOCUMENTED[name](original, back), (name, back)
        elif name in TYPE_ONLY:
            assert type(back) is type(original), (name, type(back))
        else:
            assert same_value(original, back), (name, back)

        run = fusion_verify.run_in_process(
            fusion_verify._create_run(pipeline, fusion.BLOCK_FUSION_OFF, {}, utc_now()),
            log=lambda text: None,
        )
        assert run.status == PipelineRun.PipelineRunStatus.COMPLETED, [
            (b.block_uuid, b.status) for b in run.block_runs]
    finally:
        pipeline.delete()
