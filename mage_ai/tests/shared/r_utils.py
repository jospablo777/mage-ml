import shutil
import unittest
from functools import lru_cache
from typing import Tuple


@lru_cache(maxsize=None)
def missing_r_packages(names: Tuple[str, ...]) -> Tuple[str, ...]:
    """The packages of names that the Rscript on PATH cannot find; all of them without R."""
    if not shutil.which('Rscript'):
        return names
    from mage_ai.data_preparation.models.block.r.runtime import (
        RConfig,
        missing_packages,
    )

    return tuple(missing_packages(RConfig(project_dir=None, rscript='Rscript', rv='rv'),
                                  list(names)))


def requires_r(*packages: str):
    """Skips a test without Rscript or without packages in its library, naming them."""
    if not shutil.which('Rscript'):
        return unittest.skip(f'needs Rscript, with {", ".join(packages) or "no packages"}')
    missing = missing_r_packages(tuple(packages))
    return unittest.skipIf(
        bool(missing),
        f'needs the R packages {", ".join(missing)}: install.packages(c('
        + ', '.join(f'"{name}"' for name in missing) + '))',
    )
