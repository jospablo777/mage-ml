"""
The Compile panel's summary: units, chains of SQL blocks and the blocks left out, and
findings with worker names.
"""
from typing import Dict, List

from .base import _language, code_blocks


def summary_for(pipeline) -> Dict:
    """
    The pipeline's chains by language and its language switches: each switch between
    blocks of different languages converts the data, so single-language chains run best.
    The chains, compiled segments and the reasons blocks do not chain come from the
    planner (planning.py).
    """
    from mage_ai.orchestration import fusion, planning

    blocks = pipeline.blocks_by_uuid
    languages = sorted({_language(b) for b in code_blocks(pipeline)})
    switches = sum(
        1 for block in blocks.values() for down in (block.downstream_blocks or [])
        if down.uuid in blocks and down.language != block.language
    )
    fused = fusion.fusion_enabled(pipeline)
    # Only batch Python pipelines run in stages.
    plan = planning.plan_pipeline(pipeline) \
        if str(getattr(pipeline.type, 'value', pipeline.type)) == 'python' else None
    chains = [
        dict(
            blocks=group,
            languages=sorted({
                str(getattr(blocks[uuid].language, 'value', blocks[uuid].language))
                for uuid in group if uuid in blocks
            }),
        )
        for group in (plan.groups if plan is not None and fused else [])
        if len(group) > 1
    ]
    # The languages in pipeline order, consecutive blocks of one language merged:
    # [python ×1, rust ×2, r ×1] for a Python block, two Rust blocks and an R block.
    flow = []
    for block in code_blocks(pipeline):
        language = _language(block)
        if flow and flow[-1]['language'] == language:
            flow[-1]['blocks'] += 1
        else:
            flow.append(dict(language=language, blocks=1))
    summary = dict(
        blocks=len(blocks),
        chains=chains,
        flow=flow,
        fusion=fused,
        languages=languages,
        language_switches=switches,
    )
    if plan is not None and fused:
        summary['segments'] = plan.segments
        summary['findings'] = _with_worker_names(pipeline, plan.findings)
        sql_chains, sql_left_out = _sql_chains(pipeline, plan)
        if sql_chains or sql_left_out:
            summary.update(sql_chains=sql_chains, sql_left_out=sql_left_out)
    if str(getattr(pipeline.type, 'value', pipeline.type)) == 'streaming':
        from mage_ai.streaming.plan import stream_plan

        summary['stream'] = stream_plan(pipeline)
    # Columns blocks read that their upstream blocks do not give (columns.py).
    try:
        from mage_ai.orchestration import columns

        found = [finding.to_dict() for finding in columns.check(pipeline)]
    except Exception:
        found = []
    if found:
        summary['columns'] = found
    # Columns no downstream block reads, measured in the stored output.
    try:
        unused = [finding.to_dict() for finding in columns.unused(pipeline)]
    except Exception:
        unused = []
    if unused:
        summary['unused_columns'] = unused
    # The partitions declaration's problems (partition_state.py).
    if getattr(pipeline, 'partitions', None):
        try:
            from mage_ai.orchestration import partition_state

            problems = partition_state.check(pipeline)
        except Exception as error:
            problems = [str(error)]
        summary['partitions'] = dict(problems=problems)
    # What the last completed runs measured (advisor.py).
    try:
        from mage_ai.orchestration import advisor

        advice = advisor.advice_for(pipeline)
    except Exception:
        advice = []
    if advice:
        summary['advice'] = advice
    return summary


def _with_worker_names(pipeline, findings: List[Dict]) -> List[Dict]:
    """The planner's findings, a switch between Python workers said with the names people
    gave them ("Feast worker") rather than their aliases."""
    from mage_ai.data_preparation import environments

    if not any(f.get('code') == 'worker_switch' for f in findings):
        return findings
    try:
        workers = environments.named_workers(pipeline.repo_path)
    except environments.PipelineEnvironmentError:
        return findings

    def name(uuid):
        alias = environments.worker_selection(pipeline.get_block(uuid))
        if alias in (None, 'mage'):
            return "MageML's Python"
        worker = workers.get(alias)
        return worker.display_name if worker else alias

    named = []
    for finding in findings:
        if finding.get('code') == 'worker_switch':
            finding = dict(finding, reason=(
                f'{finding["block"]} runs in {name(finding["block"])} and {finding["next"]} '
                f'in {name(finding["next"])}: the data moves between two processes.'
            ))
        named.append(finding)
    return named


def _sql_chains(pipeline, plan):
    """
    The SQL chains of a production run (views, then the block that reads them), and each
    SQL block followed in its stage by a SQL block it does not chain with, with the
    planner's reason.
    """
    from mage_ai.data_preparation.models.constants import BlockLanguage

    chains = [
        dict(blocks=list(segment['blocks']), views=list(segment['blocks'][:-1]))
        for segment in plan.segments if segment['kind'] == 'sql'
    ]
    left_out = {}

    def sql(uuid):
        block = pipeline.get_block(uuid)
        return block is not None and block.language == BlockLanguage.SQL

    for finding in plan.findings:
        if finding['level'] == 'segment' and sql(finding['block']) and sql(finding['next']):
            left_out.setdefault(finding['block'], finding['reason'])
    return chains, [dict(block=uuid, reason=reason) for uuid, reason in left_out.items()]
