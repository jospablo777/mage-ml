from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.api.resources.mixins.spark import SparkApplicationChild


class SparkThreadResource(GenericResource, SparkApplicationChild):
    collection_parents = ('spark_executors',)
    @classmethod
    async def collection(self, _query, _meta, user, **kwargs):
        parent_model = self.parent_of(kwargs, 'spark_executor', 'spark_threads')

        return self.build_result_set(
            await self.build_api().threads(
                executor_id=parent_model.id,
            ),
            user,
            **kwargs,
        )
