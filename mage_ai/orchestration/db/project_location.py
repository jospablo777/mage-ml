"""
A project's rows when the project moves to another path (L-285).

Triggers (pipeline_schedule.repo_path), jobs (generic_job.repo_path) and secrets
(secret.repo_name) are kept under the project's path. A project restored from a backup at
another path, or moved there, saw none of them: the triggers made in the app never ran, its
secrets and run history were gone from the CLI and the API, its triggers.yaml was made again
under new ids, and those ran the schedules' last times again. A run the backup held as
running stayed so for good.

The database records where each project_uuid (metadata.yaml) lives (ProjectLocation). At
start, before the scheduler syncs triggers.yaml, a project found at another path than the
recorded one gets its rows re-pointed, when the old path no longer holds a project with
that uuid: a folder that is gone or holds another project. The uuid is the identity, so a
database several projects share cannot re-point the wrong one. Two live copies of a project
(the old path still holds the uuid) move nothing: the server warns and names the command.

A database from before this version has no record: rows under another path whose folder
is gone only get a warning naming them and the command (mage db repoint), and nothing
changes. Keying the rows by project_uuid instead of a path is the long-term fix (PID-1).
"""
import logging
import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import yaml

logger = logging.getLogger(__name__)


class RepointError(Exception):
    """Re-pointing would lose or mix rows; nothing was changed."""

    def __init__(self, problems: List[str]):
        super().__init__('\n'.join(problems))
        self.problems = problems


@dataclass
class Repointed:
    triggers: int = 0
    secrets: int = 0
    jobs: int = 0
    duplicates_removed: List[str] = field(default_factory=list)

    def as_dict(self) -> Dict:
        return dict(triggers=self.triggers, secrets=self.secrets, jobs=self.jobs,
                    duplicates_removed=self.duplicates_removed)

    def __str__(self) -> str:
        text = f'{self.triggers} trigger(s), {self.secrets} secret(s), {self.jobs} job(s)'
        if self.duplicates_removed:
            text += (f'; {len(self.duplicates_removed)} trigger(s) made again here since were '
                     f'removed: {", ".join(self.duplicates_removed)}')
        return text


def project_uuid_at(path: str) -> Optional[str]:
    """The project_uuid in path/metadata.yaml, or None (no folder, no file, no uuid)."""
    try:
        with open(os.path.join(path, 'metadata.yaml'), encoding='utf-8') as file:
            config = yaml.safe_load(file) or {}
    except (OSError, yaml.YAMLError):
        return None
    found = config.get('project_uuid') if isinstance(config, dict) else None
    return str(found) if found else None


def _forms(path: str) -> List[str]:
    from mage_ai.orchestration.db.models.schedules import repo_path_forms

    forms = repo_path_forms(path)
    stripped = path.rstrip(os.sep)
    if stripped and stripped not in forms:
        forms.append(stripped)
    return forms


def counts_by_path() -> Dict[str, Dict[str, int]]:
    """Rows of the three path-keyed tables by the path they are kept under."""
    from sqlalchemy import func

    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.models.schedules import GenericJob, PipelineSchedule
    from mage_ai.orchestration.db.models.secrets import Secret

    found: Dict[str, Dict[str, int]] = {}
    for column, kind in ((PipelineSchedule.repo_path, 'triggers'),
                         (Secret.repo_name, 'secrets'),
                         (GenericJob.repo_path, 'jobs')):
        for path, count in db_connection.session.query(column, func.count()).filter(
            column.isnot(None),
        ).group_by(column).all():
            found.setdefault(path, dict(triggers=0, secrets=0, jobs=0))[kind] = count
    return found


def orphaned_paths(repo_path: str) -> Dict[str, Dict[str, int]]:
    """Paths other than the project's that rows are kept under and whose folder is gone."""
    mine = set(_forms(repo_path))
    return {
        path: counts for path, counts in counts_by_path().items()
        if path not in mine and not os.path.exists(path)
    }


def _describe(counts: Dict[str, int]) -> str:
    return (f'{counts.get("triggers", 0)} trigger(s), {counts.get("secrets", 0)} secret(s), '
            f'{counts.get("jobs", 0)} job(s)')


def repoint(old_path: str, new_path: str, dry_run: bool = False) -> Repointed:
    """
    Moves the triggers, secrets and jobs kept under old_path to new_path, in one transaction.
    A trigger new_path already has under the same pipeline and name (made again from
    triggers.yaml by a server started before this ran) is removed when it has no runs, and
    the old one, which has the run history, is kept; one with runs stops the move. A secret
    both paths have stops it too. Nothing changes when RepointError is raised.
    """
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.models.schedules import (
        GenericJob,
        PipelineRun,
        PipelineSchedule,
    )
    from mage_ai.orchestration.db.models.secrets import Secret

    old_forms = _forms(old_path)
    new_forms = _forms(new_path)
    if set(old_forms) & set(new_forms):
        raise RepointError([f'{old_path} is the project\'s own path; nothing to re-point.'])
    session = db_connection.session
    try:
        old_triggers = PipelineSchedule.query.filter(
            PipelineSchedule.repo_path.in_(old_forms),
        ).all()
        here = {
            (trigger.pipeline_uuid, trigger.name): trigger
            for trigger in PipelineSchedule.query.filter(
                PipelineSchedule.repo_path.in_(new_forms),
            ).all()
        }
        problems, duplicates = [], []
        for trigger in old_triggers:
            twin = here.get((trigger.pipeline_uuid, trigger.name))
            if twin is None:
                continue
            runs = PipelineRun.query.filter(PipelineRun.pipeline_schedule_id == twin.id).count()
            if runs:
                problems.append(
                    f'Trigger {trigger.pipeline_uuid}/{trigger.name} is under both paths, and '
                    f'the one here (id {twin.id}) has {runs} run(s): delete one of the two '
                    'triggers first.'
                )
            else:
                duplicates.append(twin)
        old_secret_names = {
            name for (name,) in session.query(Secret.name).filter(
                Secret.repo_name.in_(old_forms),
            ).all()
        }
        both = sorted(old_secret_names & {
            name for (name,) in session.query(Secret.name).filter(
                Secret.repo_name.in_(new_forms),
            ).all()
        })
        for name in both:
            problems.append(
                f'Secret {name} is set under both paths: delete the one set here '
                '(mage secrets delete) or the old one first.'
            )
        if problems:
            raise RepointError(problems)

        result = Repointed(
            triggers=len(old_triggers),
            secrets=len(old_secret_names),
            jobs=GenericJob.query.filter(GenericJob.repo_path.in_(old_forms)).count(),
            duplicates_removed=[f'{t.pipeline_uuid}/{t.name} (id {t.id})' for t in duplicates],
        )
        if dry_run:
            return result
        for twin in duplicates:
            # With its occurrence claims, which a new trigger could otherwise inherit.
            twin.delete(commit=False)
        session.flush()
        PipelineSchedule.query.filter(PipelineSchedule.repo_path.in_(old_forms)).update(
            {PipelineSchedule.repo_path: new_path}, synchronize_session=False,
        )
        Secret.query.filter(Secret.repo_name.in_(old_forms)).update(
            {Secret.repo_name: new_path}, synchronize_session=False,
        )
        GenericJob.query.filter(GenericJob.repo_path.in_(old_forms)).update(
            {GenericJob.repo_path: new_path}, synchronize_session=False,
        )
        session.commit()
        session.expire_all()
        return result
    except Exception:
        session.rollback()
        raise


def record(project_uuid: str, repo_path: str) -> None:
    """Records repo_path (resolved) as where project_uuid lives."""
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.models.schedules import ProjectLocation

    real = os.path.realpath(repo_path)
    row = ProjectLocation.query.filter(ProjectLocation.project_uuid == project_uuid).first()
    if row is None:
        db_connection.session.add(ProjectLocation(project_uuid=project_uuid, repo_path=real))
    elif row.repo_path != real:
        row.repo_path = real
    db_connection.session.commit()


def relocate_at_start(repo_path: Optional[str] = None,
                      project_uuid: Optional[str] = None,
                      move: bool = True) -> Optional[Tuple[str, Repointed]]:
    """
    At server start, before the scheduler syncs triggers.yaml: records where the project
    lives and re-points its rows when it moved (see the module). Returns (old path, what
    moved) when it moved them. Never stops the start: a failure is logged.

    Only an instance that runs the scheduler moves rows (move=True). Instances that share
    one database can mount the project at different paths (a web server pod and a scheduler
    pod), and each sees the other's path as gone: each start re-pointed every row to its own
    path, and the other instance's triggers and secrets vanished until it restarted. So a
    web server only warns and records nothing (move=False), and a scheduler moves nothing
    while another live scheduler holds the project's lease.
    """
    from mage_ai.orchestration.db import db_connection

    try:
        from mage_ai.data_preparation.repo_manager import get_project_uuid
        from mage_ai.orchestration.db.models.schedules import ProjectLocation
        from mage_ai.settings.platform.constants import project_platform_activated
        from mage_ai.settings.repo import get_repo_path

        if project_platform_activated():
            return None
        repo_path = repo_path or get_repo_path()
        project_uuid = project_uuid or get_project_uuid()
        if not repo_path or not project_uuid:
            return None
        real = os.path.realpath(repo_path)
        row = ProjectLocation.query.filter(
            ProjectLocation.project_uuid == str(project_uuid),
        ).first()
        if row is None:
            for path, counts in orphaned_paths(repo_path).items():
                logger.warning(
                    'The metadata database keeps %s under %s, which does not exist; this '
                    'project is at %s. If the project moved here (a restore at another path), '
                    'stop the server and run: mage db repoint %s --from %s',
                    _describe(counts), path, repo_path, repo_path, path,
                )
            if move:
                record(str(project_uuid), repo_path)
            return None
        old = row.repo_path
        if old == real:
            return None
        if project_uuid_at(old) == str(project_uuid):
            logger.warning(
                'This project (uuid %s) is at %s, and a copy with the same uuid is at %s, '
                'where its triggers, secrets and runs are kept: nothing was re-pointed. If '
                'this copy replaces the other, stop the servers and run: '
                'mage db repoint %s --from %s',
                project_uuid, repo_path, old, repo_path, old,
            )
            return None
        if not move:
            logger.warning(
                'This project (uuid %s) is at %s; its triggers, secrets and jobs are kept '
                'under %s (%s). This instance does not run the scheduler, so it changes '
                'nothing: the scheduler instance re-points them at its start, or run: '
                'mage db repoint %s --from %s',
                project_uuid, repo_path, old, _describe(counts_by_path().get(old, {})),
                repo_path, old,
            )
            return None
        from mage_ai.orchestration import scheduler_lease

        holder = scheduler_lease.live_holder(say=lambda seconds, holder: logger.warning(
            'A scheduler lease row of %s exists; waiting %.0f s to see whether it is alive '
            'before re-pointing the rows of %s.', holder, seconds, old,
        ))
        if holder:
            logger.error(
                'This project (uuid %s) is at %s here, and a live scheduler (%s) runs it with '
                'its rows kept under %s: nothing was re-pointed. Instances that share a '
                'database must mount the project at the same path.',
                project_uuid, repo_path, holder, old,
            )
            return None
        try:
            # repo_path as get_repo_path() gives it, the form the app writes for new rows;
            # record() keeps the realpath. repo_path_forms matches either.
            moved = repoint(old, repo_path)
        except RepointError as error:
            logger.error(
                'This project moved from %s to %s, and its triggers, secrets and jobs could '
                'not be re-pointed: %s Fix that, then run: mage db repoint %s --from %s',
                old, repo_path, ' '.join(error.problems), repo_path, old,
            )
            return None
        record(str(project_uuid), repo_path)
        logger.warning(
            'This project moved from %s to %s (project_uuid %s): re-pointed %s.',
            old, repo_path, project_uuid, moved,
        )
        return old, moved
    except Exception:
        logger.exception('Recording where the project lives failed; nothing was re-pointed.')
        try:
            db_connection.session.rollback()
        except Exception:
            pass
        return None
