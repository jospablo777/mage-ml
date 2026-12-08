"""
Column governance (GOVERNANCE.md): tags on the columns of registered datasets, in
datasets.yaml, and the masking of tagged values for users whose role a tag does not allow.

    tags:
      pii:                        # built in, readers: editor
        description: Personal data
        readers: editor           # viewer, editor, admin or owner; lower roles see ***
    datasets:
      - id: customers
        pipeline: crm_daily
        block: load_customers
        columns:
          email: [pii]

A block's tagged columns are those of the datasets on it and on the blocks upstream of it
in its pipeline, by column name: a column that keeps its name keeps its tags. Masking is
for people who read stored data without running code (viewers on run pages, ColumnAtlas,
downloads, logs); whoever runs a block reads its data.
"""
import functools
import os
import re
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

import yaml

MASK = '***'
ROLES = ('viewer', 'editor', 'admin', 'owner')
BUILT_IN = {
    'pii': dict(description='Personal data', readers='editor'),
    # Reviewed and not personal: a column whose values look like emails or phones below a
    # pii column is not masked for its look (derived_pii_columns).
    'public': dict(description='Reviewed: not personal data', readers='viewer'),
}
TAG = re.compile(r'^[a-z][a-z0-9_]{0,31}$')
# What log lines may hold of a person, redacted for users who lack a tag of the pipeline.
# Best effort: patterns, not the tagged values themselves. Phones need a country code
# (+506 8888 1234) or a usual national form ((555) 123-4567, 555-123-4567), so dates and
# times do not match; card numbers must pass the Luhn check.
PATTERNS = (
    ('email', re.compile(r'[\w.+-]+@[\w-]+(?:\.[\w-]+)+')),
    ('national id', re.compile(r'\b\d{3}-\d{2}-\d{4}\b')),
    ('phone', re.compile(
        r'(?<![\w+])\+\d{1,3}(?:[ .-]?\(?\d{1,4}\)?){2,5}(?!\w)'
        r'|\(\d{3}\) ?\d{3}[ .-]\d{4}\b'
        r'|\b\d{3}[.-]\d{3}[.-]\d{4}\b'
    )),
    # Card numbers start with 2 to 6 (Mastercard, Visa, Amex, Discover): not timestamps in
    # milliseconds, which start with 1.
    ('card', re.compile(r'\b[2-6](?:[ -]?\d){12,18}\b')),
)


def _luhn(text: str) -> bool:
    digits = [int(c) for c in text if c.isdigit()]
    total = 0
    for index, digit in enumerate(reversed(digits)):
        if index % 2:
            digit *= 2
            if digit > 9:
                digit -= 9
        total += digit
    return 13 <= len(digits) <= 19 and total % 10 == 0


def _matches(label: str, pattern, text: str):
    for found in pattern.finditer(text):
        if label != 'card' or _luhn(found.group()):
            yield found


class TagError(Exception):
    pass


def definitions(repo_path: str) -> Dict[str, Dict[str, str]]:
    """The tags a project knows: the built-in pii and those of datasets.yaml's tags."""
    from mage_ai.data_preparation.datasets import _path

    found = {name: dict(value) for name, value in BUILT_IN.items()}
    try:
        with open(_path(repo_path), encoding='utf-8') as file:
            document = yaml.safe_load(file) or {}
    except FileNotFoundError:
        return found
    except yaml.YAMLError as error:
        raise TagError(f'datasets.yaml is not valid YAML: {error}')
    declared = document.get('tags') if isinstance(document, dict) else None
    if declared is None:
        return found
    if not isinstance(declared, dict):
        raise TagError('datasets.yaml: tags is a mapping of tag names.')
    for name, settings in declared.items():
        if not TAG.match(str(name)):
            raise TagError(f'Tag {name!r}: lowercase letters, digits and _.')
        settings = settings or {}
        if not isinstance(settings, dict):
            raise TagError(f'Tag {name}: its settings are a mapping.')
        readers = settings.get('readers', found.get(name, {}).get('readers', 'editor'))
        if readers not in ROLES:
            raise TagError(f'Tag {name}: readers is one of {", ".join(ROLES)}.')
        found[str(name)] = dict(description=str(settings.get('description') or ''),
                                readers=readers)
    return found


def check_columns(value: Any, known: Iterable[str]) -> Dict[str, List[str]]:
    """A dataset's columns setting: column name to a list of known tags."""
    if value in (None, {}):
        return {}
    if not isinstance(value, dict):
        raise TagError('columns maps column names to lists of tags.')
    known = set(known)
    checked = {}
    for column, tags in value.items():
        if isinstance(tags, str):
            tags = [tags]
        if not isinstance(tags, list) or not all(isinstance(t, str) for t in tags):
            raise TagError(f'Column {column}: its tags are a list of tag names.')
        unknown = sorted(set(tags) - known)
        if unknown:
            raise TagError(f'Column {column}: unknown tags {", ".join(unknown)} '
                           f'(known: {", ".join(sorted(known))}).')
        if tags:
            checked[str(column)] = sorted(set(tags))
    return checked


def tagged_columns(repo_path: str, pipeline_uuid: str, block_uuid: str) -> Dict[str, Set[str]]:
    """
    Column name to tags, for the outputs of a block: its datasets' tags, those carried from
    the blocks upstream of it by column name, and, in a SQL block, those of the columns each
    output column is made of (its query's column lineage): `SELECT email AS contact` keeps
    contact masked. By name only, a renamed column lost its tags and showed (I-935).
    """
    from mage_ai.data_preparation import datasets
    from mage_ai.data_preparation.models.pipeline import Pipeline

    entries = [e for e in datasets.load(repo_path)
               if e.get('pipeline') == pipeline_uuid and e.get('columns')]
    if not entries:
        return {}
    own: Dict[str, Dict[str, Set[str]]] = {}
    for entry in entries:
        found = own.setdefault(entry.get('block'), {})
        for column, tags in (entry.get('columns') or {}).items():
            if isinstance(tags, str):
                tags = [tags]
            found.setdefault(str(column), set()).update(tags or [])
    pipeline = Pipeline.get(pipeline_uuid, repo_path=repo_path, check_if_exists=True)
    if pipeline is None:
        return {k: set(v) for k, v in (own.get(block_uuid) or {}).items()}

    memo: Dict[str, Dict[str, Set[str]]] = {}

    def tags_at(uuid: str, path: frozenset) -> Dict[str, Set[str]]:
        if uuid in memo:
            return memo[uuid]
        found = {k: set(v) for k, v in (own.get(uuid) or {}).items()}
        block = pipeline.get_block(uuid)
        parents = [p for p in (block.upstream_blocks or [])] if block else []
        parent_tags = []
        for parent in parents:
            if parent.uuid in path:
                parent_tags.append({})
                continue
            carried = tags_at(parent.uuid, path | {parent.uuid})
            parent_tags.append(carried)
            for column, tags in carried.items():
                found.setdefault(column, set()).update(tags)
        if block is not None and any(parent_tags):
            for column, sources in _query_sources(pipeline, block, parents).items():
                for index, source_column in sources:
                    tags = parent_tags[index].get(source_column) if index < len(parent_tags) \
                        else None
                    if tags:
                        found.setdefault(column, set()).update(tags)
            for column, tags in _renamed_columns(pipeline, block, parents, parent_tags,
                                                 found).items():
                found.setdefault(column, set()).update(tags)
            if any('pii' in tags for carried in parent_tags for tags in carried.values()):
                for column in _derived_pii_columns(pipeline, block, found):
                    found.setdefault(column, set()).add('pii')
        memo[uuid] = found
        return found

    return tags_at(block_uuid, frozenset([block_uuid]))


def _renamed_columns(pipeline, block, parents, parent_tags,
                     carried: Dict[str, Set[str]]) -> Dict[str, Set[str]]:
    """
    Tags of upstream columns a Python, R or Rust block renamed (df.rename(columns={'email':
    'contact'})): code is not read, so its stored output is compared with its parents'. A
    tagged upstream column missing by name from the output, whose values an untagged output
    column has exactly (same length, type and values), gives that column its tags. Reads
    data only when a tagged column is missing by name; a filtered or transformed copy is not
    matched (GOVERNANCE.md). By name only, a renamed column showed to readers without the tag.
    """
    from mage_ai.data_preparation import column_lineage
    from mage_ai.data_preparation.models.constants import BlockLanguage

    if block.language == BlockLanguage.SQL:
        return {}
    found: Dict[str, Set[str]] = {}
    # The editor's outputs, and those of the newest run with both blocks' outputs: a
    # pipeline run only by its schedule has no editor outputs, and its runs' outputs are
    # what viewers read.
    for partition, path in _outputs_of(pipeline, block.uuid):
        try:
            names = column_lineage._names(path)
        except Exception:
            continue
        present = set(names)
        candidates = tuple(n for n in names if n not in carried)[:column_lineage.MAX_COLUMNS]
        for index, parent in enumerate(parents):
            tagged = {c: t for c, t in (parent_tags[index] if index < len(parent_tags) else {})
                      .items() if t and c not in present}
            if not tagged or not candidates:
                continue
            parent_path = column_lineage._parquet(pipeline, parent.uuid, 'output_0', partition)
            if parent_path is None:
                continue
            try:
                matches = _equal_columns(_identity(parent_path), tuple(sorted(tagged)),
                                         _identity(path), candidates)
            except Exception:
                continue
            for source, targets in matches:
                for target in targets:
                    found.setdefault(target, set()).update(tagged[source])
    return found


def _outputs_of(pipeline, block_uuid: str) -> List[Tuple[Optional[str], str]]:
    """
    A block's stored output files, as (partition, path): the editor's (partition None) and
    the newest scheduled run's ("<schedule id>/<partition>"), where they exist.
    """
    from mage_ai.data_preparation import column_lineage

    found = []
    path = column_lineage._parquet(pipeline, block_uuid, 'output_0', None)
    if path is not None:
        found.append((None, path))
    partition = _newest_run_partition(pipeline, block_uuid)
    if partition is not None:
        path = column_lineage._parquet(pipeline, block_uuid, 'output_0', partition)
        if path is not None:
            found.append((partition, path))
    return found


def _newest_run_partition(pipeline, block_uuid: str) -> Optional[str]:
    """The newest scheduled run partition holding the block's output, or None."""
    from mage_ai.data_preparation.models.constants import VARIABLE_DIR

    root = os.path.join(pipeline.variable_manager.pipeline_path(pipeline.uuid), VARIABLE_DIR)
    newest = None
    try:
        schedules = [d for d in os.listdir(root) if d.isdigit()]
    except OSError:
        return None
    for schedule in schedules:
        try:
            partitions = os.listdir(os.path.join(root, schedule))
        except OSError:
            continue
        for partition in partitions:
            if newest is not None and partition <= newest[1]:
                continue
            if os.path.isfile(os.path.join(root, schedule, partition, block_uuid, 'output_0',
                                           'data.parquet')):
                newest = (schedule, partition)
    return f'{newest[0]}/{newest[1]}' if newest else None


# A column is personal by its look when this share of its sampled values match a pattern.
DERIVED_PII_SHARE = 0.5
DERIVED_PII_SAMPLE = 1000


def _derived_pii_columns(pipeline, block, carried: Dict[str, Set[str]]) -> List[str]:
    """
    Untagged text columns of a block below a pii column whose values look like emails,
    phones, national ids or card numbers (PATTERNS): a transformed copy,
    df['email'].str.lower(), kept no tag and showed to readers without pii (G6). Only below
    pii, where personal data can flow; a column tagged public (reviewed) is left as it is.
    Reads at most DERIVED_PII_SAMPLE values of each candidate, cached by the file.
    """
    from mage_ai.data_preparation import column_lineage

    found: List[str] = []
    for _, path in _outputs_of(pipeline, block.uuid):
        try:
            names = column_lineage._names(path)
        except Exception:
            continue
        candidates = tuple(n for n in names
                           if not (carried.get(n) or set()) & {'pii', 'public'}
                           and n not in found)
        if not candidates:
            continue
        try:
            found.extend(_columns_that_look_personal(_identity(path),
                                                     candidates[:column_lineage.MAX_COLUMNS]))
        except Exception:
            continue
    return found


@functools.lru_cache(maxsize=256)
def _columns_that_look_personal(output: Tuple[str, int, int],
                                columns: Tuple[str, ...]) -> Tuple[str, ...]:
    import polars as pl

    frame = pl.scan_parquet(output[0]).select(list(columns)).head(DERIVED_PII_SAMPLE * 4).collect()
    found = []
    for name in columns:
        series = frame[name]
        if series.dtype not in (pl.String, pl.Categorical) and not isinstance(
                series.dtype, pl.Enum):
            continue
        values = [v for v in series.cast(pl.String).drop_nulls().to_list() if v.strip()]
        values = values[:DERIVED_PII_SAMPLE]
        if not values:
            continue
        personal = sum(
            1 for value in values
            if any(next(_matches(label, pattern, value), None) is not None
                   for label, pattern in PATTERNS)
        )
        if personal / len(values) >= DERIVED_PII_SHARE:
            found.append(name)
    return tuple(found)


def _identity(path: str) -> Tuple[str, int, int]:
    stat = os.stat(path)
    return path, stat.st_mtime_ns, stat.st_size


# Rows past which outputs are not compared (a full read of both columns per tagged column).
RENAME_MAX_ROWS = 10_000_000


@functools.lru_cache(maxsize=256)
def _equal_columns(source: Tuple[str, int, int], source_columns: Tuple[str, ...],
                   output: Tuple[str, int, int], output_columns: Tuple[str, ...],
                   ) -> Tuple[Tuple[str, Tuple[str, ...]], ...]:
    """
    For each source column, the output columns with exactly its values. Keyed by each
    file's path, modification time and size, so a page asking again reads nothing.
    """
    import polars as pl
    import pyarrow.parquet as pq

    if pq.read_metadata(output[0]).num_rows > RENAME_MAX_ROWS:
        return ()
    names = set(pq.read_schema(source[0]).names)
    wanted = [c for c in source_columns if c in names]
    if not wanted:
        return ()
    upstream = pl.read_parquet(source[0], columns=wanted)
    downstream = pl.read_parquet(output[0], columns=list(output_columns))
    if upstream.height != downstream.height:
        return ()
    found = []
    for column in wanted:
        values = upstream[column]
        same = tuple(
            name for name in output_columns
            if downstream[name].dtype == values.dtype and downstream[name].equals(values)
        )
        if same:
            found.append((column, same))
    return tuple(found)


def _query_sources(pipeline, block, parents) -> Dict[str, List[Tuple[int, str]]]:
    """A SQL block's output columns and the upstream columns each is made of, as (index of
    the upstream block, column); {} for other blocks or a query that does not parse."""
    from mage_ai.data_preparation import column_lineage
    from mage_ai.data_preparation.models.constants import BlockLanguage

    if block.language != BlockLanguage.SQL or not block.content:
        return {}
    dialect = column_lineage.DIALECTS.get((block.configuration or {}).get('data_provider'))
    schema = []
    for index, parent in enumerate(parents, start=1):
        path = column_lineage._parquet(pipeline, parent.uuid, 'output_0', None)
        names = ()
        if path:
            try:
                names = tuple(column_lineage._names(path))
            except Exception:
                names = ()
        schema.append((column_lineage.PLACEHOLDER.format(index), names))
    return _parsed_sources(block.content, dialect, tuple(schema))


@functools.lru_cache(maxsize=256)
def _parsed_sources(content: str, dialect: Optional[str],
                    schema: Tuple[Tuple[str, Tuple[str, ...]], ...]):
    """Cached per query and upstream columns: masking runs on each output request."""
    import sqlglot
    from sqlglot import exp
    from sqlglot.lineage import lineage

    from mage_ai.data_preparation import column_lineage

    query = column_lineage.UPSTREAM.sub(
        lambda m: column_lineage.PLACEHOLDER.format(m.group(1)), content)
    query = column_lineage.TEMPLATE.sub("'__mageml_value'", query)
    tables = {name: {c: 'TEXT' for c in names} for name, names in schema if names}
    placeholders = {name: index for index, (name, _) in enumerate(schema)}
    try:
        names = [n for n in sqlglot.parse_one(query, read=dialect).named_selects if n != '*']
    except Exception:
        return {}
    found: Dict[str, List[Tuple[int, str]]] = {}
    for name in names[:column_lineage.MAX_COLUMNS]:
        try:
            node = lineage(name, query, schema=tables or None, dialect=dialect)
        except Exception:
            continue
        for leaf in node.walk():
            if leaf.downstream or not isinstance(leaf.source, exp.Table):
                continue
            index = placeholders.get(leaf.source.name)
            if index is not None:
                found.setdefault(name, []).append((index, leaf.name.split('.')[-1]))
    return found


def may_read(user, readers: str) -> bool:
    from mage_ai.api.utils import (
        has_at_least_admin_role,
        has_at_least_editor_role,
        has_at_least_viewer_role,
        is_owner,
    )
    from mage_ai.data_preparation.repo_manager import get_project_uuid
    from mage_ai.orchestration.constants import Entity

    check = dict(viewer=has_at_least_viewer_role, editor=has_at_least_editor_role,
                 admin=has_at_least_admin_role, owner=is_owner)[readers]
    if readers == 'owner':
        from mage_ai.settings import REQUIRE_USER_AUTHENTICATION
        from mage_ai.shared.environments import is_test

        if user is None or (not REQUIRE_USER_AUTHENTICATION and not is_test()):
            return True
    return bool(check(user, Entity.PROJECT, get_project_uuid()))


def masked_columns(repo_path: str, pipeline_uuid: str, block_uuid: str, user) -> Set[str]:
    """The columns of a block's outputs this user sees masked."""
    tagged = tagged_columns(repo_path, pipeline_uuid, block_uuid)
    if not tagged:
        return set()
    known = definitions(repo_path)
    hidden_tags = {t for t, d in known.items() if not may_read(user, d['readers'])}
    return {column for column, tags in tagged.items() if tags & hidden_tags}


def masked_for_request(repo_path: str, pipeline_uuid: str, block_uuid: str, user) -> Set[str]:
    """masked_columns for an API answer: settings that cannot be read refuse it (400), so
    nothing is shown unmasked because datasets.yaml has an error."""
    from mage_ai.api.errors import ApiError
    from mage_ai.data_preparation.datasets import DatasetError

    try:
        return masked_columns(repo_path, pipeline_uuid, block_uuid, user)
    except (TagError, DatasetError) as error:
        raise ApiError(dict(code=400, type='record_invalid',
                            message=f'Column tags: {error} Outputs are not shown until it '
                                    'is fixed.'))


def hidden_tags_in_pipeline(repo_path: str, pipeline_uuid: str, user) -> Set[str]:
    """The tags on any column of a pipeline's datasets that this user may not read."""
    from mage_ai.data_preparation import datasets

    used = set()
    for entry in datasets.load(repo_path):
        if entry.get('pipeline') == pipeline_uuid:
            for tags in (entry.get('columns') or {}).values():
                used.update([tags] if isinstance(tags, str) else (tags or []))
    if not used:
        return set()
    known = definitions(repo_path)
    return {t for t in used if t in known and not may_read(user, known[t]['readers'])}


def _missing(value: Any) -> bool:
    if value is None:
        return True
    try:
        return value != value  # NaN, pandas' NA and NaT
    except (TypeError, ValueError):
        return False


def mask_value(value: Any) -> Any:
    """*** for a value; missing stays missing, as None."""
    return None if _missing(value) else MASK


def mask_rows(columns: List[str], rows: List[List[Any]], masked: Set[str]) -> List[List[Any]]:
    """Rows of a table (lists in the order of columns) with the masked columns' values
    replaced."""
    positions = [i for i, name in enumerate(columns) if str(name) in masked]
    if not positions:
        return rows
    result = []
    for row in rows:
        row = list(row)
        for i in positions:
            if i < len(row):
                row[i] = mask_value(row[i])
        result.append(row)
    return result


def mask_frame(frame, masked: Set[str]):
    """A pandas or polars DataFrame with the masked columns' values replaced (a copy)."""
    names = [c for c in frame.columns if str(c) in masked]
    if not names:
        return frame
    try:
        import polars as pl

        if isinstance(frame, pl.DataFrame):
            return frame.with_columns([
                pl.when(pl.col(c).is_null()).then(None).otherwise(pl.lit(MASK)).alias(c)
                for c in names
            ])
    except ImportError:
        pass
    import pandas as pd

    frame = frame.copy()
    for column in names:
        values = frame[column]
        frame[column] = pd.Series([None if missing else MASK for missing in values.isna()],
                                  index=values.index, dtype=object)
    return frame


def mask_csv_lines(lines: List[str], masked: Set[str]) -> List[str]:
    """A table as CSV lines (header first), with the masked columns' values replaced."""
    import csv
    import io

    if not lines or not masked:
        return lines
    rows = list(csv.reader(io.StringIO('\n'.join(lines))))
    header, body = rows[0], rows[1:]
    positions = [i for i, name in enumerate(header) if name in masked]
    if not positions:
        return lines
    out = io.StringIO()
    writer = csv.writer(out, lineterminator='\n')
    writer.writerow(header)
    for row in body:
        row = list(row)
        for i in positions:
            if i < len(row) and row[i] != '':
                row[i] = MASK
        writer.writerow(row)
    return out.getvalue().strip('\n').split('\n')


def mask_outputs(outputs: Any, masked: Set[str]) -> Any:
    """Block outputs as the API returns them (a list of outputs, or one), with the masked
    columns of their tables replaced: sample_data (columns and rows) and CSV lines."""
    if not masked or not outputs:
        return outputs
    if isinstance(outputs, list):
        return [mask_outputs(o, masked) for o in outputs]
    if not isinstance(outputs, dict):
        return outputs
    found = dict(outputs)
    sample = found.get('sample_data')
    if isinstance(sample, dict) and isinstance(sample.get('columns'), list):
        found['sample_data'] = dict(sample, rows=mask_rows(
            [str(c) for c in sample['columns']], sample.get('rows') or [], masked))
    if isinstance(found.get('table'), list) and found['table'] and \
            all(isinstance(line, str) for line in found['table']):
        found['table'] = mask_csv_lines(found['table'], masked)
    if isinstance(found.get('outputs'), list):
        found['outputs'] = mask_outputs(found['outputs'], masked)
    return found


# The statistics of a column that hold no value of it.
COUNT_STATISTICS = ('count', 'count_distinct', 'null_value_count', 'null_value_rate',
                    'unique_value_rate', 'max_null_seq')


def mask_analysis(analysis: Any, masked: Set[str]) -> Any:
    """A block output's analysis (statistics, insights, sample) without the masked
    columns' values: their statistics keep counts and rates, their insights are left out."""
    if not masked or not isinstance(analysis, dict):
        return analysis
    found = dict(analysis)
    statistics = found.get('statistics')
    if isinstance(statistics, dict):
        kept = {}
        for key, value in statistics.items():
            column, _, measure = str(key).rpartition('/')
            if column in masked and measure not in COUNT_STATISTICS:
                continue
            kept[key] = value
        found['statistics'] = kept

    def about_masked(item) -> bool:
        feature = item.get('feature') if isinstance(item, dict) else None
        return isinstance(feature, dict) and str(feature.get('uuid')) in masked

    def without(value):
        # Per-column data is keyed by the column's name (scatter_plot_labels.email).
        if isinstance(value, list):
            return [without(v) for v in value if not about_masked(v)]
        if isinstance(value, dict):
            return {k: without(v) for k, v in value.items() if str(k) not in masked}
        return value

    if 'insights' in found:
        found['insights'] = without(found['insights'])
    return mask_outputs(found, masked)


# A comparison's text where it may quote values the reader may not see.
DETAIL_HIDDEN = ('The comparison\'s details are hidden: the output has tagged columns your '
                 'role may not read.')


def mask_preview(preview: Any, masked_by_block: Dict[str, Set[str]],
                 hidden_tags: bool = False) -> Any:
    """
    A change preview (orchestration/previews.py) for a reader: in each block's comparison,
    the sample keys of rows added, removed or changed show masked values for the block's
    masked columns, and a text detail (pandas quotes the values it compared) is hidden when
    the block has any. Errors are redacted by pattern when the pipeline has tags the reader
    may not read, as logs are. They showed every value to viewers.
    """
    if not isinstance(preview, dict):
        return preview
    found = dict(preview)
    if hidden_tags and found.get('error'):
        found['error'] = redact_text(found['error'])
    blocks = found.get('blocks')
    if not isinstance(blocks, list):
        return found
    shown = []
    for block in blocks:
        if not isinstance(block, dict):
            shown.append(block)
            continue
        block = dict(block)
        masked = masked_by_block.get(block.get('block_uuid')) or set()
        if hidden_tags:
            for key in ('error', 'reason'):
                if isinstance(block.get(key), str):
                    block[key] = redact_text(block[key])
        outputs = block.get('outputs')
        if masked and isinstance(outputs, dict):
            block['outputs'] = {
                name: _mask_comparison(output, masked) for name, output in outputs.items()
            }
        shown.append(block)
    found['blocks'] = shown
    return found


def _mask_comparison(output: Any, masked: Set[str]) -> Any:
    if not isinstance(output, dict):
        return output
    output = dict(output)
    if output.get('detail'):
        output['detail'] = DETAIL_HIDDEN
    diff = output.get('diff')
    if isinstance(diff, dict) and isinstance(diff.get('samples'), dict):
        samples = {}
        for kind, rows in diff['samples'].items():
            samples[kind] = [
                {k: (mask_value(v) if str(k) in masked else v) for k, v in row.items()}
                if isinstance(row, dict) else row
                for row in (rows if isinstance(rows, list) else [])
            ]
        output['diff'] = dict(diff, samples=samples)
    return output


def redact_text(text: Optional[str]) -> Optional[str]:
    if not text:
        return text
    for label, pattern in PATTERNS:
        spans = [m.span() for m in _matches(label, pattern, text)]
        for start, end in reversed(spans):
            text = text[:start] + MASK + text[end:]
    return text


# ------------------------------------------------------------ suggestions

def suggest(columns: List[str], rows: Optional[List[List[Any]]] = None) -> Dict[str, str]:
    """Columns that look personal, with why: by name (data_samples.PERSONAL), or by most of
    their sample values (emails, phone numbers, card numbers, national ids)."""
    from mage_ai.data_samples import BARE_NAME, PERSONAL

    found = {}
    for index, column in enumerate(columns):
        name = str(column)
        if PERSONAL.search(name.lower()) or BARE_NAME.match(name):
            found[name] = 'its name'
            continue
        values = [str(row[index]) for row in (rows or [])
                  if index < len(row) and row[index] not in (None, '')]
        if len(values) < 3:
            continue
        for label, pattern in PATTERNS:
            matching = sum(1 for v in values if pattern.fullmatch(v.strip()) and
                           (label != 'card' or _luhn(v)))
            if matching / len(values) >= 0.8:
                found[name] = f'its values look like {label}s'
                break
    return found
