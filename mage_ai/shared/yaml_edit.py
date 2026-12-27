"""
Changes a YAML file a person wrote by changing only the lines that differ. Dumping the data
again dropped the file's comments, its order and its style, so a one-word change was a
rewritten file in Git (F-38).

    text = yaml_edit.rewrite(text, data)

gives a text that loads as `data`. The result is read back before it is returned: a file with
something this module does not edit (anchors, merge keys) is dumped whole, as before.
"""
from typing import Any, Optional

import yaml


def rewrite(text: Optional[str], data: Any) -> str:
    """The text with the changes that make it load as data."""
    text = text or ''
    try:
        current = yaml.safe_load(text)
        if _same(current, data):
            return text
        if current:
            for _ in range(10_000):
                text = _change(text, yaml.compose(text, Loader=yaml.SafeLoader), current, data)
                current = yaml.safe_load(text)
                if _same(current, data):
                    return text
    except (yaml.YAMLError, _NotEditable):
        pass
    return yaml.safe_dump(data, sort_keys=False, allow_unicode=True)


class _NotEditable(Exception):
    """A change this module does not know how to make in place."""


def _same(one: Any, other: Any) -> bool:
    if type(one) is not type(other):
        return False
    if isinstance(one, dict):
        return one.keys() == other.keys() and all(_same(one[k], other[k]) for k in one)
    if isinstance(one, list):
        return len(one) == len(other) and all(map(_same, one, other))
    return one == other


def _change(text: str, node: yaml.Node, old: Any, new: Any) -> str:
    """The text with the first difference between the node and the new value made."""
    if isinstance(node, yaml.MappingNode) and not node.flow_style and isinstance(new, dict) \
            and new:
        return _change_mapping(text, node, old, new)
    if isinstance(node, yaml.SequenceNode) and not node.flow_style and isinstance(new, list) \
            and new:
        return _change_sequence(text, node, old, new)
    if not node.start_mark.index and isinstance(node, yaml.CollectionNode):
        raise _NotEditable
    start, end = node.start_mark.index, _end(text, node)
    return text[:start] + _one_line(new) + text[end:]


def _change_mapping(text: str, node: yaml.MappingNode, old: dict, new: dict) -> str:
    if len(old) != len(node.value):
        raise _NotEditable  # a merge key, or a key given twice
    pairs = list(zip(old, node.value))
    for position, (name, (key, value)) in enumerate(pairs):
        if name in new:
            if _same(old[name], new[name]):
                continue
            if _in_place(value, new[name]):
                return _change(text, value, old[name], new[name])
            colon = _colon(text, key)
            return text[:colon] + _value(new[name], key.start_mark.column) \
                + text[max(colon, _end(text, value)):]
        start = key.start_mark.index
        if not text[_line_start(text, start):start].strip():
            return text[:_line_start(text, start)] + text[_after_line(text, _pair_end(
                text, key, value)):]
        if position + 1 == len(pairs):
            raise _NotEditable
        # The first key of a list's entry, on the line of its dash.
        return text[:start] + text[pairs[position + 1][1][0].start_mark.index:]
    name = next(name for name in new if name not in old)
    column = node.value[0][0].start_mark.column
    line = ' ' * column + _one_line(name) + ':' + _value(new[name], column) + '\n'
    return _insert(text, _pair_end(text, *node.value[-1]), line)


def _change_sequence(text: str, node: yaml.SequenceNode, old: list, new: list) -> str:
    differs = next((i for i, (a, b) in enumerate(zip(old, new)) if not _same(a, b)),
                   min(len(old), len(new)))
    if len(new) > len(old) and differs == len(old):
        column = node.start_mark.column
        item = yaml.safe_dump([new[differs]], sort_keys=False, allow_unicode=True)
        return _insert(text, _end(text, node), _indented(item, column))
    item = node.value[differs]
    if len(new) < len(old):
        start = _line_start(text, item.start_mark.index)
        # With the comments right above it, which are about it.
        while start and text[_line_start(text, start - 1):start].lstrip().startswith('#'):
            start = _line_start(text, start - 1)
        return text[:start] + text[_after_line(text, _end(text, item)):]
    return _change(text, item, old[differs], new[differs])


def _in_place(node: yaml.Node, new: Any) -> bool:
    """Whether the node's own text can become the new value where it is."""
    if isinstance(new, (dict, list)):
        kind = yaml.MappingNode if isinstance(new, dict) else yaml.SequenceNode
        return bool(new) and isinstance(node, kind) and not node.flow_style
    return isinstance(node, yaml.ScalarNode) and node.style not in ('|', '>') \
        and node.start_mark.index < node.end_mark.index


def _one_line(value: Any) -> str:
    text = yaml.safe_dump(value, default_flow_style=True, width=float('inf'), sort_keys=False,
                          allow_unicode=True)
    return text.removesuffix('\n').removesuffix('\n...')


def _value(value: Any, column: int) -> str:
    """The value as written after a key at the column, from its colon on."""
    if isinstance(value, (dict, list)) and value:
        block = yaml.safe_dump(value, sort_keys=False, allow_unicode=True)
        return '\n' + _indented(block, column + 2).rstrip('\n')
    return ' ' + _one_line(value)


def _indented(block: str, column: int) -> str:
    return ''.join(' ' * column + line for line in block.splitlines(keepends=True))


def _colon(text: str, key: yaml.Node) -> int:
    return text.index(':', key.end_mark.index) + 1


def _pair_end(text: str, key: yaml.Node, value: yaml.Node) -> int:
    return max(_colon(text, key), _end(text, value))


def _end(text: str, node: yaml.Node) -> int:
    """Where the node's text ends, without the blank lines and comments after it, which a
    block's own mark includes."""
    if isinstance(node, yaml.CollectionNode) and not node.flow_style and node.value:
        last = node.value[-1]
        return _pair_end(text, *last) if isinstance(last, tuple) else _end(text, last)
    end = node.end_mark.index
    if isinstance(node, yaml.ScalarNode) and node.style in ('|', '>'):
        end = len(text[:end].rstrip())
    return end


def _line_start(text: str, index: int) -> int:
    return text.rfind('\n', 0, index) + 1


def _after_line(text: str, index: int) -> int:
    end = text.find('\n', index)
    return len(text) if end < 0 else end + 1


def _insert(text: str, after: int, lines: str) -> str:
    at = _after_line(text, after)
    if at and text[at - 1] != '\n':
        lines = '\n' + lines
    return text[:at] + lines + text[at:]
