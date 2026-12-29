"""
Python blocks: a syntax check, variables with the name of a block's input, the imports a
Python worker lacks, and MageML modules a worker cannot import.
"""
import os
from pathlib import Path
from typing import Dict, List, Optional

from .base import DECORATED_TYPES, CompileError, Unit, _block_type, _code


def _check_python(pipeline, unit: Unit) -> None:
    import ast

    errors, taken = [], []
    for uuid in unit.block_uuids:
        block = pipeline.get_block(uuid)
        code = _code(block)
        try:
            tree = ast.parse(code, filename=block.file_path or uuid)
        except SyntaxError as error:
            errors.append(
                f'{uuid}, line {error.lineno}: {error.msg}'
                + (f'\n    {error.text.rstrip()}' if error.text else ''),
            )
            continue
        block_type = _block_type(block)
        if block_type in DECORATED_TYPES and not any(
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(
                (isinstance(d, ast.Name) and d.id == block_type)
                or (isinstance(d, ast.Call) and getattr(d.func, 'id', None) == block_type)
                for d in node.decorator_list
            )
            for node in ast.walk(tree)
        ):
            unit.warnings.append(
                f'{uuid}: no function decorated with @{block_type}, so the block has '
                'nothing to run.',
            )
        taken += _taken_by_variables(block, tree, pipeline.variables or {})
    if errors or taken:
        raise CompileError('\n\n'.join(errors + taken))
    unit.warnings.extend(_missing_imports(pipeline, unit.block_uuids))
    errors = _dynamic_blocks_in_workers(pipeline, unit.block_uuids)
    if errors:
        raise CompileError('\n\n'.join(errors))
    unit.state = 'checked'


def _taken_by_variables(block, tree, variables: Dict) -> List[str]:
    """
    A variable of the pipeline with the name of a parameter that gets an upstream output: the
    block fails when it is called, after its upstream blocks ran.
    """
    from mage_ai.orchestration.column_reads import decorated_function
    from mage_ai.shared.typed_inputs import shared_name

    # A sensor gets its upstream outputs only through *args.
    function = decorated_function(
        tree, ('custom', 'data_exporter', 'data_loader', 'transformer'))
    if function is None or function.args.kwarg is None or function.args.kwonlyargs:
        # Without **kwargs it gets no variables; keyword-only names are bound by name.
        return []
    arguments = function.args
    filled = (arguments.posonlyargs + arguments.args)[:len(block.upstream_block_uuids or [])]
    return [
        f'{block.uuid}, line {function.lineno}: {shared_name(function.name, argument.arg)}'
        for argument in filled if argument in arguments.args and argument.arg in variables
    ]


def _dynamic_blocks_in_workers(pipeline, uuids: List[str]) -> List[str]:
    """Dynamic and replicated blocks set to run in a Python worker: their runs would fail."""
    from mage_ai.data_preparation import environments
    from mage_ai.data_preparation.models.block.dynamic.utils import (
        is_dynamic_block,
        is_dynamic_block_child,
        is_replicated_block,
    )

    try:
        workers = environments.named_workers(pipeline.repo_path)
    except environments.PipelineEnvironmentError:
        return []
    problems = []
    for uuid in uuids:
        block = pipeline.get_block(uuid)
        worker = workers.get(environments.worker_selection(block) or '')
        if worker is not None and (is_dynamic_block(block) or is_dynamic_block_child(block)
                                   or is_replicated_block(block)):
            problems.append(environments.dynamic_block_problem(uuid, worker))
    return problems


def _imported(tree) -> List[str]:
    """The top-level modules a block imports, but those inside a try: an import there may
    be optional, as when a block falls back to another library."""
    import ast

    found = []

    def visit(node, guarded):
        for child in ast.iter_child_nodes(node):
            inside = guarded or isinstance(child, ast.Try)
            if isinstance(child, ast.Import) and not guarded:
                found.extend(alias.name.split('.')[0] for alias in child.names)
            elif isinstance(child, ast.ImportFrom) and not guarded and not child.level:
                found.append((child.module or '').split('.')[0])
            visit(child, inside)

    visit(tree, False)
    return [m for m in dict.fromkeys(found) if m]


# Prints, as JSON, the modules given that this Python cannot import.
_FIND_SPECS = (
    'import importlib.util, json, sys\n'
    'print(json.dumps([m for m in sys.argv[1:] if importlib.util.find_spec(m) is None]))'
)


def _absent(python: Optional[str], modules: List[str], repo_path: str) -> List[str]:
    """The modules an interpreter cannot import (MageML's own when python is None)."""
    import importlib.util
    import json
    import subprocess

    if not modules:
        return []
    if python is None:
        return [m for m in modules if importlib.util.find_spec(m) is None]
    path = os.pathsep.join([repo_path, os.path.dirname(repo_path)])
    try:
        result = subprocess.run(
            [python, '-I', '-c', _FIND_SPECS, *modules], capture_output=True, text=True,
            timeout=30, env=dict(os.environ, PYTHONPATH=path),
        )
        return json.loads(result.stdout) if result.returncode == 0 else []
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return []


def _missing_imports(pipeline, uuids: List[str]) -> List[str]:
    """
    Each Python block's imports its environment does not have: its Python worker, or
    MageML's own Python. Warnings, not errors (an import may be optional); each names the
    workers that have the module and the two ways to fix it.
    """
    import ast
    import sys

    from mage_ai.data_preparation import environments

    repo_path = pipeline.repo_path
    try:
        workers = environments.named_workers(repo_path)
    except environments.PipelineEnvironmentError:
        return []
    project = {p.stem for p in Path(repo_path).iterdir()} | {Path(repo_path).name}
    # Where each block runs: a worker's alias, or None for MageML's Python.
    needs: Dict[Optional[str], Dict[str, List[str]]] = {}
    for uuid in uuids:
        block = pipeline.get_block(uuid)
        try:
            tree = ast.parse(_code(block))
        except SyntaxError:
            continue
        selection = environments.worker_selection(block)
        if selection not in (None, 'mage') and selection not in workers:
            continue
        if selection is None and getattr(pipeline, 'environment', None):
            # A requirements environment of the pipeline: built at run time.
            continue
        alias = None if selection in (None, 'mage') else selection
        modules = [
            m for m in _imported(tree)
            if m not in sys.stdlib_module_names and m not in project
            and m not in ('mage_ai', '__future__')
        ]
        if modules:
            needs.setdefault(alias, {})[uuid] = modules

    def interpreter(alias):
        return None if alias is None else str(workers[alias].python_executable)

    def name(alias):
        return "MageML's Python" if alias is None else \
            f'{workers[alias].display_name} ({alias})'

    warnings = []
    absent_in: Dict[Optional[str], set] = {}
    for alias, blocks in needs.items():
        if alias is not None and not workers[alias].prepared:
            continue
        wanted = sorted({m for modules in blocks.values() for m in modules})
        absent_in[alias] = set(_absent(interpreter(alias), wanted, repo_path))
    missing_anywhere = sorted(set().union(*absent_in.values())) if absent_in else []
    # Where the missing modules can be found: MageML's Python and each prepared worker.
    found_in: Dict[str, List[str]] = {m: [] for m in missing_anywhere}
    if missing_anywhere:
        candidates = [None] + [a for a, w in workers.items() if w.prepared]
        for alias in candidates:
            absent = set(_absent(interpreter(alias), missing_anywhere, repo_path))
            for module in missing_anywhere:
                if module not in absent:
                    found_in[module].append(alias)
    for alias, blocks in needs.items():
        for uuid, modules in blocks.items():
            for module in modules:
                if module not in absent_in.get(alias, ()):
                    continue
                others = [name(a) for a in found_in.get(module, []) if a != alias]
                where = f'; {", ".join(others)} has it' if others else ''
                choose = ' or choose that worker for the block' if others else ''
                if alias is None:
                    fix = f'install it in the project (requirements.txt){choose}'
                else:
                    fix = (f'add it to {workers[alias].relative_definition()}/pyproject.toml '
                           f'and run uv lock{choose}')
                warnings.append(
                    f'{uuid} imports {module}, which {name(alias)} does not have{where}: {fix}.'
                )
    warnings += _mageml_imports_in_workers(pipeline, uuids, workers)
    return warnings


# The worker gives blocks the decorators; MageML's templates import them only outside one.
_PROVIDED = ('mage_ai.data_preparation.decorators',)
# Imports each module given and prints "<module>\t<missing module>" for each that fails on
# a module the interpreter does not have.
_IMPORT_PROBE = (
    'import importlib, sys\n'
    'for name in sys.argv[1:]:\n'
    '    try:\n'
    '        importlib.import_module(name)\n'
    '    except ModuleNotFoundError as error:\n'
    '        print(f"{name}\\t{error.name}")\n'
    '    except Exception:\n'
    '        pass\n'
)


def _mageml_imports_in_workers(pipeline, uuids: List[str], workers) -> List[str]:
    """
    MageML's own modules a block in a Python worker imports (a connector from a block
    template), imported in the worker: MageML's code is on its path, its packages are not.
    """
    import ast
    import subprocess

    from mage_ai.data_preparation import environments

    wanted: Dict[str, Dict[str, List[str]]] = {}
    for uuid in uuids:
        block = pipeline.get_block(uuid)
        alias = environments.worker_selection(block)
        worker = workers.get(alias) if alias else None
        if worker is None or not worker.prepared:
            continue
        try:
            tree = ast.parse(_code(block))
        except SyntaxError:
            continue
        modules = sorted({
            name for name in _imported_modules(tree)
            if name.split('.')[0] == 'mage_ai' and name not in _PROVIDED
        })
        if modules:
            wanted.setdefault(alias, {})[uuid] = modules
    warnings = []
    from mage_ai.data_preparation.warm_workers import MAGEML_PATH

    for alias, blocks in wanted.items():
        worker = workers[alias]
        modules = sorted({m for found in blocks.values() for m in found})
        try:
            probe = subprocess.run(
                [str(worker.python_executable), '-c', _IMPORT_PROBE, *modules],
                capture_output=True, text=True, timeout=120, cwd=pipeline.repo_path,
                env={**os.environ, 'PYTHONPATH': str(MAGEML_PATH)},
            )
        except (OSError, subprocess.TimeoutExpired):
            continue
        missing = dict(line.split('\t', 1) for line in probe.stdout.splitlines() if '\t' in line)
        for uuid, found in blocks.items():
            for module in found:
                if module not in missing:
                    continue
                package = missing[module].split('.')[0]
                warnings.append(
                    f"{uuid} imports MageML's {module}, which needs {package}; "
                    f'{worker.display_name} ({alias}) does not have it: add {package} to '
                    f'{worker.relative_definition()}/pyproject.toml and run uv lock, or run '
                    "the block in MageML's Python."
                )
    return warnings


def _imported_modules(tree) -> List[str]:
    """The full names of the modules a file imports."""
    import ast

    names = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names += [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            names.append(node.module)
    return names
