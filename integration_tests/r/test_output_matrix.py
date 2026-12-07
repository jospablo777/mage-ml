# ruff: noqa: E501
"""
Every hard value an R block can return, through the editor's run, the preview, CSV download,
a Python block and an R block after it, and a scheduled run (Q0/Q1; I-981;
docs/guides/blocks/block-outputs.mdx).
"""
import textwrap

import pytest

from integration_tests.workers.test_worker_pipelines import pipeline_of

R_VALUES = {
    'factor_na': 'data.frame(f = factor(c("a", NA, "b")))',
    'ordered_factor': 'data.frame(o = factor(c("lo", "hi"), levels = c("lo", "hi"), ordered = TRUE))',
    'dates': 'data.frame(d = as.Date(c("2026-01-02", NA)))',
    'posixct_tz': 'data.frame(t = as.POSIXct(c("2026-01-02 10:00:00", NA), tz = "America/Costa_Rica"))',
    'difftime': 'data.frame(d = as.difftime(c(1.5, NA), units = "hours"))',
    'list_column': 'tibble::tibble(l = list(1:3, "a", NULL))',
    'nested_tibble': 'tibble::tibble(id = 1:2, inner = list(tibble::tibble(x = 1), tibble::tibble(x = 2:3)))',
    'complex': 'data.frame(c = complex(real = 1, imaginary = 2))',
    'raw': 'data.frame(r = I(list(as.raw(c(1, 255)), as.raw(0))))',
    'integer64': 'data.frame(i = bit64::as.integer64(c("9007199254740993", NA)))',
    'nan_inf_na': 'data.frame(x = c(NaN, Inf, -Inf, NA))',
    'na_character': 'data.frame(s = c("a", NA_character_, ""))',
    'odd_names': 'data.frame(check.names = FALSE, `año ñ` = 1, `a b` = 2, `1x` = 3)',
    'repeated_names': 'data.frame(check.names = FALSE, a = 1, a = 2)',
    'empty_frame': 'data.frame(a = integer(0))',
    'wide': 'as.data.frame(matrix(0, nrow = 2, ncol = 2000))',
    'matrix': 'matrix(1:6, nrow = 2)',
    'named_list': 'list(a = 1, b = "x", c = list(d = TRUE))',
    'vector': 'c(1.5, 2.5, NA)',
    'null': 'NULL',
    'function_value': 'function(x) x + 1',
    'huge_string': 'data.frame(s = c(strrep("x", 5e6), "y"))',
    'utf8': 'data.frame(s = c("ñandú 🐍", "日本"))',
}

PYTHON_SAME = '''
@transformer
def same(data, *args, **kwargs):
    return data
'''
R_SAME = '''
#* @transformer
same <- function(data, ...) {
  data
}
'''


@pytest.mark.parametrize('name', list(R_VALUES))
def test_an_r_output_takes_every_path(mage_project, name):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.data_preparation.models.variables.constants import VariableType
    from mage_ai.orchestration import fusion, fusion_verify
    from mage_ai.orchestration.db.models.schedules import PipelineRun
    from mage_ai.shared.dates import utc_now

    pipeline = pipeline_of(mage_project, [('py', 'transformer', None, PYTHON_SAME)])
    try:
        load = Block.create(f'{pipeline.uuid}_load', 'data_loader', mage_project,
                            pipeline=pipeline, language='r')
        with open(load.file_path, 'w') as file:
            file.write(textwrap.dedent(f'''
                #* @data_loader
                load_data <- function(...) {{
                  {R_VALUES[name]}
                }}
            '''))
        r_after = Block.create(f'{pipeline.uuid}_r', 'transformer', mage_project,
                               pipeline=pipeline, language='r', upstream_block_uuids=[load.uuid])
        with open(r_after.file_path, 'w') as file:
            file.write(R_SAME)
        pipeline = Pipeline.get(pipeline.uuid, repo_path=mage_project)
        py_after = next(b for b in pipeline.blocks_by_uuid.values() if b.language == 'python')
        pipeline.update_block(py_after, upstream_block_uuids=[load.uuid])
        pipeline = Pipeline.get(pipeline.uuid, repo_path=mage_project)
        load, py_after, r_after = (pipeline.get_block(b.uuid) for b in (load, py_after, r_after))

        load.execute_sync(from_notebook=True)
        for output in load.get_outputs(sample_count=10):
            assert 'could not be shown' not in str(output.get('text_data') or ''), output
        load.get_outputs(csv_lines_only=True, sample=False, variable_type=VariableType.DATAFRAME)
        py_after.execute_sync(from_notebook=True)
        r_after.execute_sync(from_notebook=True)
        r_after.get_outputs(sample_count=10)

        run = fusion_verify.run_in_process(
            fusion_verify._create_run(pipeline, fusion.BLOCK_FUSION_OFF, {}, utc_now()),
            log=lambda text: None,
        )
        assert run.status == PipelineRun.PipelineRunStatus.COMPLETED, [
            (b.block_uuid, b.status) for b in run.block_runs]
    finally:
        pipeline.delete()
