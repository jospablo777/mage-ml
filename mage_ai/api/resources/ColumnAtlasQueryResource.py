from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.column_atlas.errors import AtlasError
from mage_ai.orchestration.db import safe_db_query
from mage_ai.settings.repo import get_repo_path


class ColumnAtlasQueryResource(GenericResource):
    """
    Queries over a stored block output for ColumnAtlas: metadata, row counts, row windows
    and column summaries. POST /api/column_atlas_queries with a source (pipeline, block,
    output variable, optional block run) and an action. The policy checks the user's access
    to the pipeline; the source is resolved again on every request.
    """

    @classmethod
    @safe_db_query
    async def create(cls, payload: Dict, user, **kwargs) -> 'ColumnAtlasQueryResource':
        from mage_ai.column_atlas import files, masking
        from mage_ai.column_atlas.service import get_service
        from mage_ai.column_atlas.sources import parse_source, resolve, source_dict
        from mage_ai.data_preparation import column_tags

        action = payload.get('action')
        if files.is_file_source(payload.get('source')):
            return await cls._file_query(action, payload, user, **kwargs)
        try:
            service = get_service()
            source = parse_source(payload.get('source'))
            repo_path = get_repo_path(user=user)
            resolved = resolve(source, repo_path)
            # Columns tagged for roles above this user's: masked (column_tags.py).
            masked = column_tags.masked_columns(
                repo_path, source.pipeline_uuid, source.block_uuid, user,
            )
            ids = {}
            if masked:
                metadata = await service.query('metadata', source, resolved, {})
                ids = masking.masked_ids(metadata, masked)
                masking.check_view(payload, ids)
            result = masking.apply(
                action, await service.query(action, source, resolved, payload), ids,
            )
        except masking.MaskedColumnError as error:
            raise ApiError(dict(ApiError.UNAUTHORIZED_ACCESS, message=str(error)))
        except column_tags.TagError as error:
            raise ApiError(dict(code=400, message=str(error), type='column_atlas_error',
                                errors=[]))
        except AtlasError as error:
            raise ApiError(dict(
                code=error.status,
                message=str(error),
                type='column_atlas_error',
                errors=[],
            ))
        return cls(dict(action=action, result=result, source=source_dict(source)),
                   user, **kwargs)

    @classmethod
    async def _file_query(cls, action, payload: Dict, user, **kwargs):
        """A data file of the project (column_atlas/files.py). Files carry no column tags;
        the policy asks what reading the file's text asks (viewer on the project)."""
        from mage_ai.column_atlas import files
        from mage_ai.column_atlas.service import get_service

        source = None
        try:
            service = get_service()
            source = files.parse_file_source(payload.get('source'))
            try:
                resolved = files.resolve(source)
            except files.AtlasReading as reading:
                if action != 'metadata':
                    raise
                return cls(dict(action=action, result=reading.result(),
                                source=files.source_dict(source)), user, **kwargs)
            result = await service.query(action, source, resolved, payload)
            if action == 'metadata':
                result = dict(result, file_bytes=resolved.size)
        except AtlasError as error:
            raise ApiError(dict(
                code=error.status,
                message=str(error),
                type='column_atlas_error',
                errors=[],
            ))
        return cls(dict(action=action, result=result, source=files.source_dict(source)),
                   user, **kwargs)
