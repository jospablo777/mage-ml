from __future__ import annotations

from mage_ai.data.models.pyarrow.shared import Base
from mage_ai.shared.loaded import lazy_module

pa = lazy_module('pyarrow')


class Table(Base):
    def __init__(self, target: pa.Table, **kwargs):
        super().__init__(target, **kwargs)
