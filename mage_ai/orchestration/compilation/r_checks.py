"""
R blocks: a parse check, with the line and column of what R could not read.
"""
import re

from .base import CompileError, Unit

# Parses each file given; prints "<path>\t<message>" for each that does not parse, with
# the message's lines joined by \x1f.
_R_PARSE = (
    'for (path in commandArgs(trailingOnly = TRUE)) tryCatch('
    'parse(text = readLines(path, warn = FALSE), keep.source = FALSE), '
    'error = function(e) cat(path, "\\t", gsub("\\n", "\\x1f", conditionMessage(e)), '
    '"\\n", sep = ""))'
)
# <text>:3:32: unexpected ')'
_R_POSITION = re.compile(r'^<text>:(\d+):(\d+): ?')


def _check_r(pipeline, unit: Unit) -> None:
    import os
    import subprocess

    from mage_ai.data_preparation.models.block.r import runtime

    paths = {}
    for uuid in unit.block_uuids:
        block = pipeline.get_block(uuid)
        if block.file_path and os.path.isfile(block.file_path):
            paths[os.path.abspath(block.file_path)] = uuid
    if not paths:
        unit.state = 'checked'
        return
    rscript = runtime.r_config(pipeline.repo_path).rscript
    result = subprocess.run(
        [rscript, '--vanilla', '-e', _R_PARSE, *paths],
        capture_output=True, text=True, timeout=120,
    )
    if result.returncode != 0:
        raise CompileError(f'R could not check the blocks:\n{result.stderr.strip()}')
    errors = []
    for line in result.stdout.splitlines():
        path, _, message = line.partition('\t')
        uuid = paths.get(os.path.abspath(path), path)
        lines = message.split('\x1f')
        position = _R_POSITION.match(lines[0])
        if position:
            lines[0] = f'line {position.group(1)}, column {position.group(2)}: ' \
                + lines[0][position.end():]
        errors.append(f'{uuid}: ' + '\n    '.join(lines).rstrip())
    if errors:
        raise CompileError('\n\n'.join(errors))
    unit.state = 'checked'
