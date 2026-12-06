"""
The engine's gateway reads runs from Mage's database itself (gateway_shadow), with column
lists of its own. A column the server adds must reach those lists, or the gateway's answers
differ from the server's: `block_run.queued_at` (0.6.0) did not, and only the scheduler
soak job showed it, three runs in a row. These checks fail at once instead.
"""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SHADOW = ROOT / 'mage_ai/pipeline_services/service/crates/service/src/gateway_shadow'


def rust_list(path: Path, constant: str) -> list:
    """The names in a `const NAME: &[...] = &[...]` of the Rust source, in order."""
    text = path.read_text()
    found = re.search(rf'const {constant}: &\[[^\]]*\] = &\[(.*?)\n\];', text, re.S)
    assert found, f'{constant} is not in {path.name}'
    body = re.sub(r'//[^\n]*', '', found.group(1))
    return re.findall(r'"([a-z_]+)"', body)


class GatewayColumnsTest(unittest.TestCase):
    def test_block_run_fields_are_every_column_of_block_run(self):
        from mage_ai.orchestration.db.models.schedules import BlockRun

        columns = {column.name for column in BlockRun.__table__.columns}
        fields = rust_list(SHADOW / 'fields.rs', 'BLOCK_RUN_FIELDS')
        self.assertEqual(set(fields), columns,
                         'add the column to BLOCK_RUN_FIELDS (gateway_shadow/fields.rs)')
        self.assertEqual(len(fields), len(set(fields)))

    def test_block_run_columns_for_ordering_are_every_column(self):
        from mage_ai.orchestration.db.models.schedules import BlockRun

        columns = {column.name for column in BlockRun.__table__.columns}
        ordering = rust_list(SHADOW / 'block_runs.rs', 'BLOCK_RUN_COLUMNS')
        self.assertEqual(set(ordering), columns,
                         'add the column to BLOCK_RUN_COLUMNS (gateway_shadow/block_runs.rs)')

    def test_run_fields_are_the_presenters_default_attributes(self):
        from mage_ai.api.presenters.PipelineRunPresenter import PipelineRunPresenter
        from mage_ai.orchestration.db.models.schedules import PipelineRun

        fields = rust_list(SHADOW / 'fields.rs', 'RUN_FIELDS')
        self.assertEqual(sorted(fields), sorted(PipelineRunPresenter.default_attributes))
        columns = {column.name for column in PipelineRun.__table__.columns}
        self.assertLessEqual(set(fields), columns)
