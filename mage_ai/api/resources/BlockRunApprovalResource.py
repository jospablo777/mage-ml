from typing import Dict

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource


def _actor(user) -> str:
    return getattr(user, 'email', None) or getattr(user, 'username', None) or 'unknown user'


def _entry(block_run) -> Dict:
    from mage_ai.orchestration import approvals

    pipeline_run = block_run.pipeline_run
    return dict(
        id=block_run.id,
        block_uuid=block_run.block_uuid,
        pipeline_run_id=block_run.pipeline_run_id,
        pipeline_uuid=pipeline_run.pipeline_uuid if pipeline_run else None,
        **approvals.state(block_run),
    )


class BlockRunApprovalResource(GenericResource):
    """
    Approval steps (orchestration/approvals.py): GET /api/block_run_approvals lists the block
    runs that wait for an approval (pipeline_uuid filters them); GET and PUT
    /api/block_run_approvals/<block run id> read and decide one, with decision approve or
    reject and an optional comment. API writes are in the audit log.
    """

    @classmethod
    def collection(cls, query_arg, meta, user, **kwargs):
        from mage_ai.orchestration import approvals

        pipeline_uuid = (query_arg.get('pipeline_uuid') or [None])[0]
        return cls.build_result_set(
            [_entry(b) for b in approvals.pending(pipeline_uuid)], user, **kwargs,
        )

    @classmethod
    def member(cls, pk, user, **kwargs) -> 'BlockRunApprovalResource':
        from mage_ai.orchestration.db.models.schedules import BlockRun

        block_run = BlockRun.query.filter(BlockRun.id == int(pk)).first()
        if block_run is None:
            raise ApiError(dict(code=404, message=f'Block run {pk} does not exist.'))
        return cls(_entry(block_run), user, **kwargs)

    async def update(self, payload: Dict, **kwargs) -> None:
        from mage_ai.orchestration import approvals
        from mage_ai.orchestration.db.models.schedules import BlockRun

        block_run = BlockRun.query.filter(BlockRun.id == int(self.model['id'])).first()
        try:
            approvals.decide(
                block_run, payload.get('decision'), _actor(self.current_user),
                payload.get('comment') or '',
            )
        except approvals.ApprovalError as error:
            raise ApiError(dict(code=409, message=str(error)))
        self.model = _entry(block_run)
