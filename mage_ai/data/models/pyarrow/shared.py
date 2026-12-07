from __future__ import annotations

from typing import Dict, Optional, Union

from mage_ai.data.tabular.utils import DeserializedBatch, deserialize_batch
from mage_ai.shared.loaded import lazy_module
from mage_ai.shared.models import Delegator

pa = lazy_module('pyarrow')
ds = lazy_module('pyarrow.dataset')


class Base(Delegator):
    def __init__(
        self,
        target: Union[pa.RecordBatch, ds.TaggedRecordBatch, pa.Table],
        object_metadata: Optional[Dict[str, str]] = None,
    ):
        self.target = target
        self.delegate = Delegator(self.target)
        self.object_metadata = object_metadata

    def deserialize(self) -> DeserializedBatch:
        return deserialize_batch(self.target, object_metadata=self.object_metadata)
