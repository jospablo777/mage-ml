"""
MageML's code for a Python worker. The folder above goes on the worker's PYTHONPATH, which
Python reads before the worker's own packages, so it holds this package alone: with MageML's
site-packages there, a worker with pandas 2 imported MageML's pandas 3 (F-32).

It stands in for the installed package: `import mage_ai` returns that one.
"""
import importlib.util
import sys
from pathlib import Path

_installed = Path(__file__).resolve().parents[4]
_spec = importlib.util.spec_from_file_location(
    'mage_ai', _installed / '__init__.py', submodule_search_locations=[str(_installed)],
)
_module = importlib.util.module_from_spec(_spec)
sys.modules['mage_ai'] = _module
_spec.loader.exec_module(_module)
