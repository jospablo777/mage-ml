"""
Puts MageML's own IBM modules (mage_ai/services/ibm) into the package as mlflow_ibm_cos, so
both behave the same. From the repository they are copied from there; from the sdist, which
holds the copies, they are taken as they are (a wheel built from the sdist, as pip and uv
build one, found no ../../mage_ai and failed).
"""
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

MODULES = ('__init__.py', 'iam.py', 'cos.py', 'mlflow_cos.py')


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version, build_data):
        root = Path(self.root)
        unpacked = root / 'mlflow_ibm_cos'
        source = unpacked if unpacked.is_dir() else root.parent.parent / 'mage_ai/services/ibm'
        for name in MODULES:
            build_data['force_include'][str(source / name)] = f'mlflow_ibm_cos/{name}'
