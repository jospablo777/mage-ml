import sys
import threading
from typing import Dict, List, Optional

from mage_ai.api.cli_jobs import CliJob
from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.settings.repo import get_repo_path


_lock = threading.Lock()
_reproductions: Dict[int, CliJob] = {}


def reproduce_command(repo_path: str, pipeline_uuid: str, run_id: int, report: str) -> List[str]:
    return [
        sys.executable, '-m', 'mage_ai.cli.main', 'reproduce',
        repo_path, pipeline_uuid, str(run_id), '--yes', '--report', report,
    ]


def _run(pk):
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    try:
        run = PipelineRun.get(int(pk))
    except (TypeError, ValueError):
        run = None
    if run is None:
        raise ApiError(dict(code=404, message='The pipeline run does not exist.'))
    return run


def _pipeline(run, repo_path: str):
    from mage_ai.data_preparation.models.pipeline import Pipeline

    pipeline = Pipeline.get(run.pipeline_uuid, repo_path=repo_path, check_if_exists=True)
    if pipeline is None:
        raise ApiError(dict(code=404, message='The pipeline does not exist.'))
    return pipeline


def _reproduction(reproduction: Optional[CliJob]) -> Optional[Dict]:
    return reproduction.state() if reproduction is not None else None


def _last_completed(run) -> Optional[int]:
    """The id of the pipeline's latest run that completed before this one, of the same
    partition for a partition's run; None when none did."""
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    query = PipelineRun.query.with_entities(PipelineRun.id).filter(
        PipelineRun.pipeline_uuid == run.pipeline_uuid,
        PipelineRun.status == PipelineRun.PipelineRunStatus.COMPLETED,
        PipelineRun.id < run.id,
    )
    if getattr(run, 'partition', None):
        query = query.filter(PipelineRun.partition == run.partition)
    found = query.order_by(PipelineRun.id.desc()).first()
    return found.id if found else None


class RunRecordResource(GenericResource):
    """
    The run record of a pipeline run (orchestration/run_records.py):
    GET /api/run_records/<pipeline run id>[?compare_with=<id>] returns what the run ran
    with, its outputs' digests and, with compare_with, what differs from another run;
    POST /api/run_records starts `mage reproduce` for a run, whose log and result the GET
    returns; DELETE stops it.
    """

    @classmethod
    def member(cls, pk, user, **kwargs) -> 'RunRecordResource':
        from mage_ai.orchestration import run_records

        run = _run(pk)
        pipeline = _pipeline(run, get_repo_path(user=user))
        model = dict(
            id=run.id,
            pipeline_run_id=run.id,
            pipeline_uuid=run.pipeline_uuid,
            reproduction=_reproduction(_reproductions.get(run.id)),
            outputs={
                b.block_uuid: (b.metrics or {}).get('outputs') for b in run.block_runs
            },
            experiments={
                b.block_uuid: (b.metrics or {}).get('mlflow') for b in run.block_runs
                if (b.metrics or {}).get('mlflow')
            },
            monitors={
                b.block_uuid: (b.metrics or {}).get('monitors') for b in run.block_runs
                if (b.metrics or {}).get('monitors')
            },
            waiting={
                b.block_uuid: (b.metrics or {}).get('waiting') for b in run.block_runs
                if (b.metrics or {}).get('waiting') and str(b.status) == 'initial'
            },
            releases={
                b.block_uuid: (b.metrics or {}).get('releases') for b in run.block_runs
                if (b.metrics or {}).get('releases')
            },
        )
        try:
            recorded = run_records.manifests(pipeline, run.id)
        except Exception as error:
            raise ApiError(dict(code=500, message=f'Reading the run record failed: {error}'))
        if recorded:
            latest = recorded[-1]
            environment = run_records.environment_document(
                pipeline, latest['environment']['digest'],
            )
            model.update(
                captures=len(recorded),
                captured_at=latest['captured_at'],
                code=dict(
                    digest=latest['code']['digest'],
                    files=len(latest['code']['files']),
                    truncated=latest['code']['truncated'],
                ),
                code_changed_between_starts=len(
                    {m['code']['digest'] for m in recorded}
                ) > 1,
                environment=dict(
                    latest['environment'],
                    packages=len(environment.get('packages') or {}),
                ),
                git=latest.get('git'),
                variables=latest['variables']['names'],
            )
        if str(run.status) in ('failed', 'cancelled'):
            from mage_ai.orchestration import incidents

            # What changed since it last worked: the page compares with this run first.
            model['last_completed'] = _last_completed(run)
            # What failed, with its error, log, usual time and the ways to recover.
            model['incident'] = incidents.summary(run, pipeline)
        query = kwargs.get('query') or {}
        compare_with = query.get('compare_with')
        if isinstance(compare_with, list):
            compare_with = compare_with[0] if compare_with else None
        if compare_with:
            other = _run(compare_with)
            if other.pipeline_uuid != run.pipeline_uuid:
                raise ApiError(dict(
                    code=400, message='Runs of the same pipeline compare; this one is not.',
                ))
            try:
                model['comparison'] = run_records.compare(pipeline, other, run)
            except run_records.RunRecordError as error:
                model['comparison_error'] = str(error)
        return cls(model, user, **kwargs)

    @classmethod
    async def create(cls, payload: Dict, user, **kwargs) -> 'RunRecordResource':
        repo_path = get_repo_path(user=user)
        run = _run(payload.get('pipeline_run_id'))
        pipeline = _pipeline(run, repo_path)
        with _lock:
            current = _reproductions.get(run.id)
            if current is not None and current.running():
                raise ApiError(dict(
                    code=409, message='A reproduction of this run is already running.',
                ))
            if current is not None:
                # One reproduction per run is kept, for its log and report.
                current.remove()
            _reproductions[run.id] = CliJob.start(
                lambda report_path: reproduce_command(
                    repo_path, pipeline.uuid, run.id, report_path,
                ),
                'mage_reproduce_api_',
            )
        return cls.member(run.id, user, **kwargs)

    async def delete(self, **kwargs):
        reproduction = _reproductions.get(self.model.get('pipeline_run_id'))
        if reproduction is not None:
            reproduction.stop()
