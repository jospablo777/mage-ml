"""
Where Python looks for a project's own code. Workers in other environments and exported
services import this module too: standard library only.
"""
import os
import sys
from importlib.machinery import BuiltinImporter, FrozenImporter, PathFinder


class _FoldersComeLast:
    """
    An installed package wins over a plain folder (no __init__.py) of the same name in the
    project or next to it. PathFinder already does it for packages in site-packages. A package
    installed as editable may have a finder of its own, which Python asks after PathFinder:
    PathFinder had answered with the folder, as a namespace package without any code (F-33).
    """

    def __init__(self):
        self.folders = []

    def find_spec(self, name, path=None, target=None):
        if path is not None or not any(
            os.path.isdir(os.path.join(folder, name)) for folder in self.folders
        ):
            return None
        found = PathFinder.find_spec(name)
        if found is None or found.loader is not None:
            return found
        for finder in list(sys.meta_path):
            if finder in (self, PathFinder, BuiltinImporter, FrozenImporter):
                continue
            find = getattr(finder, 'find_spec', None)
            spec = find(name, None) if find else None
            if spec is not None and spec.loader is not None and spec.origin:
                return spec
        return None


_FOLDERS_COME_LAST = _FoldersComeLast()


def add_project_to_sys_path(project: str) -> None:
    """
    Makes a project's code importable as `utils...` (the project's folder) and as
    `<project>.utils...` (its parent), in that order and after the installed packages: a
    folder called transformers/ does not hide the installed transformers, and a utils/ next
    to the project does not hide the project's.
    """
    for folder in (project, os.path.dirname(project)):
        if not folder:
            continue
        if folder not in sys.path:
            sys.path.append(folder)
        if folder not in _FOLDERS_COME_LAST.folders:
            _FOLDERS_COME_LAST.folders.append(folder)
    if _FOLDERS_COME_LAST not in sys.meta_path:
        before = sys.meta_path.index(PathFinder) if PathFinder in sys.meta_path else 0
        sys.meta_path.insert(before, _FOLDERS_COME_LAST)
