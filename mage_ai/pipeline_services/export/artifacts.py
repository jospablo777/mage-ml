"""
The project's files a service needs beyond its blocks: shared code and artifacts the blocks
read.
"""
import os
import re
from pathlib import Path
from typing import Dict, List, Set

from .base import SKIPPED_PROJECT_DIRS, Capture, _human, _size
from .settings import _imported_names, _imports


def _include_shared_code(capture_: Capture, problems: List[str]) -> None:
    """Adds the project modules that the exported Python files import, transitively."""
    project = capture_.project
    seen: Set[Path] = set()
    queue = [p for p in capture_.files if p.suffix == '.py']
    while queue:
        path = queue.pop()
        if path in seen:
            continue
        seen.add(path)
        # A name that is not a module matches no file.
        named = {f'{module}.{name}' for module, name in _imported_names(path)}
        for module in _imports(path) | named:
            parts = module.split('.')
            if parts[0] == project.name:
                parts = parts[1:]
            if not parts or parts[0] in SKIPPED_PROJECT_DIRS:
                continue
            candidate = project.joinpath(*parts)
            found = []
            if candidate.with_suffix('.py').is_file():
                found.append(candidate.with_suffix('.py'))
            if candidate.is_dir():
                found.extend(p for p in candidate.rglob('*.py') if '__pycache__' not in p.parts)
            # Each package's __init__.py on the way, so the import resolves.
            for depth in range(1, len(parts)):
                init = project.joinpath(*parts[:depth], '__init__.py')
                if init.is_file():
                    found.append(init)
            for item in found:
                if item not in capture_.files:
                    capture_.files.add(item)
                    queue.append(item)


# A quoted string in a block's code: a candidate path of a file the block reads.
_STRING_LITERAL = re.compile(r"""(["'])((?:(?!\1)[^\n\\]){2,300})\1""")
# Code the export already follows by imports, or writes itself.
_CODE_SUFFIXES = {'.py', '.r', '.rs', '.sql'}
_MODULE_SUFFIXES = {'.py', '.r', '.rs'}


def _include_artifacts(capture_: Capture, includes: List[str], problems: List[str]) -> None:
    """
    Model and data files the blocks read: every existing project file or folder a block
    names in a string, such as load_artifact('models/churn.cbm'), and each --include path.
    """
    from mage_ai.pipeline_services.models import ARTIFACT_LOADERS

    project = capture_.project
    found: Dict[Path, str] = {}
    # Files a Python block or --include names: their reading package goes in the image.
    python_reads: Set[Path] = set()
    for name in includes:
        candidate = project / os.path.normpath(name)
        if not candidate.resolve().is_relative_to(project.resolve()):
            problems.append(f'--include {name}: the path is outside the project.')
        elif not candidate.exists():
            problems.append(f'--include {name}: there is no such file or folder in the project.')
        else:
            found[candidate] = 'with --include'
            python_reads.add(candidate)
    for path in sorted(capture_.files):
        if path.suffix.lower() not in _CODE_SUFFIXES:
            continue
        try:
            text = path.read_text(encoding='utf-8')
        except (OSError, UnicodeDecodeError):
            continue
        for _, literal in _STRING_LITERAL.findall(text):
            name = literal.strip()
            if name.startswith('./'):
                name = name[2:]
            parts = Path(name).parts
            if not parts or name.startswith('/') or '..' in parts:
                continue
            if parts[0] in SKIPPED_PROJECT_DIRS:
                continue
            candidate = project / name
            try:
                exists = candidate.exists()
            except OSError:
                continue
            # Modules are imported and blocks are captured; SQL files a helper reads, such as
            # read_sql('sql/orders.sql'), are data the image needs.
            if not exists or candidate.suffix.lower() in _MODULE_SUFFIXES or \
                    candidate == project:
                continue
            candidate = project / os.path.normpath(name)
            found.setdefault(candidate, f'named in {path.relative_to(project)}')
            if path.suffix == '.py':
                python_reads.add(candidate)
    included = []
    for candidate, why in sorted(found.items()):
        files = [candidate] if candidate.is_file() else [
            p for p in candidate.rglob('*') if p.is_file() and '__pycache__' not in p.parts
        ]
        capture_.files.update(files)
        module = ARTIFACT_LOADERS.get(candidate.suffix.lower(), (None, None))[1]
        if module and candidate in python_reads:
            capture_.artifact_modules.add(module)
        included.append((candidate, why))
    # A note per file, or one for them all when there are many, so they do not bury the
    # other notes.
    if len(included) > 3:
        size = sum(_size(c) for c, _ in included)
        capture_.notes.append(
            f'Included {len(included)} files the blocks name ({_human(size)}): '
            f'{", ".join(str(c.relative_to(project)) for c, _ in included)}.'
        )
    else:
        for candidate, why in included:
            capture_.notes.append(
                f'Included {candidate.relative_to(project)} ({_human(_size(candidate))}), '
                f'{why}.'
            )
