"""
Registered datasets for reports and data apps (do_not_commit/.../DATA_APPS.md):

    from mage_ai.apps import dataset

    sales = dataset('daily_sales')          # pandas
    sales = dataset('daily_sales', as_polars=True)

The latest completed output of the dataset's block (datasets.yaml). A report or an app runs
in its own process; MAGE_REPO_PATH, which MageML sets for them, names the project.
"""
import os
from typing import Any, Optional

from mage_ai.apps.environment import CHILD_PROCESS_ENV_VAR


class DatasetNotReady(LookupError):
    """No such dataset, or no completed run of its block yet."""


def dataset(dataset_id: str, as_polars: bool = False, repo_path: Optional[str] = None) -> Any:
    from mage_ai.settings.repo import REPO_PATH_ENV_VAR, get_repo_path, set_repo_path

    repo = repo_path or os.getenv(REPO_PATH_ENV_VAR) or get_repo_path()
    set_repo_path(repo)

    from mage_ai.data_preparation import datasets
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.orchestration.db import db_connection

    entries = {e['id']: e for e in datasets.load(repo)}
    entry = entries.get(dataset_id)
    if entry is None:
        names = ', '.join(sorted(entries)) or 'none'
        raise DatasetNotReady(f'No dataset {dataset_id} in datasets.yaml (datasets: {names}).')
    db_connection.start_session()
    try:
        done = next((run for run in datasets._latest_runs(entry['pipeline'], entry['block'],
                                                          50)
                     if datasets._status(run) == 'completed'), None)
        partition = done.pipeline_run.execution_partition if done else None
        run_id = done.pipeline_run_id if done else None
    finally:
        # In a report or an app (Streamlit runs each script run on a thread of its own),
        # the thread's session held a database connection until it was collected: give it
        # back after each read.
        if os.getenv(CHILD_PROCESS_ENV_VAR):
            db_connection.session.remove()
    if done is None:
        raise DatasetNotReady(
            f'Dataset {dataset_id} has no completed run of {entry["pipeline"]} / '
            f'{entry["block"]} yet.'
        )
    pipeline = Pipeline.get(entry['pipeline'], repo_path=repo)
    stored = pipeline.variable_manager.get_variable_object(
        entry['pipeline'], entry['block'], entry['output'], partition=partition,
    )
    path = stored.variable_path
    # A missing output read as {}: the report then failed on a dict, far from the cause.
    if not str(path).startswith(('s3', 'gs')) and not os.path.exists(path):
        raise DatasetNotReady(
            f'Dataset {dataset_id}: the output of run {run_id} is not stored '
            f'at {path} (removed, or written to another variables folder).'
        )
    value = pipeline.variable_manager.get_variable(
        entry['pipeline'], entry['block'], entry['output'], partition=partition,
    )
    if as_polars:
        import polars as pl

        return pl.from_pandas(value) if not isinstance(value, pl.DataFrame) else value
    return value
