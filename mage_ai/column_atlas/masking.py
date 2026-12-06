"""
ColumnAtlas results for a user who sees some columns masked (column_tags.py): rows show ***
for their values, their summaries keep counts and drop values (top values, histogram labels,
metrics), metadata marks them, and a view that filters or sorts by one is refused: a filter
on a guessed value would tell, by the count of rows, whether someone is in the data.
Results are cached for every user, so masking works on copies.
"""
import copy
from typing import Any, Dict, Set

from mage_ai.data_preparation.column_tags import mask_value


class MaskedColumnError(Exception):
    pass


def masked_ids(metadata: Dict[str, Any], masked: Set[str]) -> Dict[int, str]:
    return {c['id']: c['name'] for c in metadata.get('columns') or []
            if str(c.get('name')) in masked}


def check_view(payload: Dict[str, Any], ids: Dict[int, str]) -> None:
    view = payload.get('view') or {}
    if not isinstance(view, dict):
        return
    for kind in ('filters', 'sort'):
        for item in view.get(kind) or []:
            column_id = item.get('column_id') if isinstance(item, dict) else None
            if column_id in ids:
                raise MaskedColumnError(
                    f'{ids[column_id]} is masked for your role: it cannot be used to '
                    f'{"filter" if kind == "filters" else "sort"}.'
                )


def apply(action: str, result: Dict[str, Any], ids: Dict[int, str]) -> Dict[str, Any]:
    if not ids:
        return result
    if action == 'metadata':
        result = dict(result, columns=[
            dict(c, masked=True) if c.get('id') in ids else c for c in result['columns']
        ])
    elif action == 'rows':
        positions = [i for i, column_id in enumerate(result.get('column_ids') or [])
                     if column_id in ids]
        if positions:
            rows = []
            for row in result.get('rows') or []:
                row = list(row)
                for i in positions:
                    row[i] = mask_value(row[i])
                rows.append(row)
            result = dict(result, rows=rows)
    elif action == 'summaries':
        summaries = []
        for summary in result.get('summaries') or []:
            if summary.get('column_id') in ids:
                summary = dict(copy.deepcopy(summary), top_values=[], histogram=[], metrics={},
                               masked=True)
            summaries.append(summary)
        result = dict(result, summaries=summaries)
    return result
