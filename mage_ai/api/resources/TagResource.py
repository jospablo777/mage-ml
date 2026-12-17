from mage_ai.api.resources.DatabaseResource import DatabaseResource
from mage_ai.cache.tag import TagCache
from mage_ai.orchestration.db import safe_db_query
from mage_ai.orchestration.db.models.tags import Tag
from mage_ai.shared.array import unique_by


class TagResource(DatabaseResource):
    model_class = Tag
    # A tag is its name: one saved without it made the list below answer 500 for everyone
    # (Linux campaign, L-143).
    create_requires = (('name',),)
    payload_nonempty = ('name',)
    payload_types = dict(name=str)

    @classmethod
    @safe_db_query
    async def collection(self, query, meta, user, **kwargs):
        cache = await TagCache.initialize_cache()
        tag_uuids = cache.get_tags().keys()
        # One saved without a name before (L-143) is left out.
        tags = sorted(
            unique_by(
                [t for t in Tag.query.all() if t.name] + [Tag(name=uuid) for uuid in tag_uuids],
                lambda x: x.name,
            ),
            key=lambda x: x.name,
        )

        return self.build_result_set(
            tags,
            user,
            **kwargs,
        )
