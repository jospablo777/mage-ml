import json
import os
import shlex
import sys
from typing import List, Union

import typer
from rich import print

from mage_ai.cli.app import (
    INIT_PROJECT_PATH_DEFAULT,
    INIT_PROJECT_TYPE_DEFAULT,
    RUN_RUNTIME_VARS_DEFAULT,
    _e,
    app,
)
from mage_ai.cli.utils import parse_runtime_variables, parse_var_options
from mage_ai.data_preparation.repo_manager import ProjectType
from mage_ai.services.newrelic import initialize_new_relic
from mage_ai.shared.constants import ENV_VAR_INSTANCE_TYPE, InstanceType
from mage_ai.shared.import_path import add_project_to_sys_path

INIT_CLUSTER_TYPE_DEFAULT = typer.Option(
    None,
    help='type of instance to create for workspace management',
)


INIT_PROJECT_UUID_DEFAULT = typer.Option(
    None,
    help='project uuid for the new project',
)


START_PROJECT_PATH_DEFAULT = typer.Argument(
    os.getcwd(), help='path of the MageML project to be loaded.'
)


START_HOST_DEFAULT = typer.Option(
    None,
    help='the address to answer on: localhost (this machine only) by default, every '
    'interface in a container; 0.0.0.0 answers other machines. MAGE_LISTEN_ADDRESS sets '
    'the default.',
)


START_PORT_DEFAULT = typer.Option('6789', help='specify the port.')


START_MANAGE_INSTANCE_DEFAULT = typer.Option('0', help='')


START_DBT_DOCS_INSTANCE_DEFAULT = typer.Option('0', help='')


START_INSTANCE_TYPE_DEFAULT = typer.Option(
    InstanceType.SERVER_AND_SCHEDULER.value, help='specify the instance type.'
)


START_PROJECT_TYPE_DEFAULT = typer.Option(
    ProjectType.STANDALONE.value,
    help='create project of this type if does not exist, options are main, sub, or standalone',
)


START_CLUSTER_TYPE_DEFAULT = typer.Option(
    None,
    help='type of instance to create for workspace management',
)


START_PROJECT_UUID_DEFAULT = typer.Option(
    None,
    help='set project uuid for the repo that is being started',
)


RUN_PROJECT_PATH_DEFAULT = typer.Argument(
    ..., help='path of the MageML project that contains the pipeline; the current folder '
         'when it is left out.'
)


RUN_PIPELINE_UUID_DEFAULT = typer.Argument(..., help='uuid of the pipeline to be run.')


# On, as in runs a trigger starts: a pipeline run from the command line skipped its blocks'
# tests unless asked, so a block whose test failed passed here and failed when scheduled.
RUN_TEST_DEFAULT = typer.Option(
    True, '--test/--no-test',
    help="run each block's tests, as triggered runs do; --no-test skips them.",
)


RUN_BLOCK_UUID_DEFAULT = typer.Option(None, help='uuid of the block to be run.')


RUN_EXECUTION_PARTITION_DEFAULT = typer.Option(None, help='')


RUN_EXECUTOR_TYPE_DEFAULT = typer.Option(None, help='')


RUN_CALLBACK_URL_DEFAULT = typer.Option(None, help='')


RUN_BLOCK_RUN_ID_DEFAULT = typer.Option(None, help='')


RUN_PIPELINE_RUN_ID_DEFAULT = typer.Option(None, help='')


RUN_SKIP_SENSORS_DEFAULT = typer.Option(False, help='specify if the sensors should be skipped.')
RUN_RETRY_DEFAULT = typer.Option(
    True, '--retry/--no-retry',
    help='retry a failed block as its retry_config says, as triggered runs do; --no-retry '
         'runs each block once.')


RUN_VAR_DEFAULT = typer.Option(
    None, '--var', help='a runtime variable, key=value; repeat for more. Values that read as '
    'JSON keep their type (2, true, [1, 2]); others are text. Overrides --runtime-vars.',
)


RUN_RECORD_DEFAULT = typer.Option(
    True, '--record/--no-record',
    help='record the run as a pipeline run of the "Command line" trigger when it ends, with '
    'its run record, for mage run-diff and mage reproduce.',
)


RUN_CLEAN_AFTER_SUCCESS_DEFAULT = typer.Option(
    None, '--clean-after-success/--no-clean-after-success',
    help='remove the outputs the run stored once it succeeds (a failed run keeps them for '
    'debugging); by default as clean_after_success in the pipeline\'s metadata.yaml says.',
)


RUN_MAX_PARALLEL_DEFAULT = typer.Option(
    None, help='most stages that run at once (default: the pipeline\'s block_run_limit, '
    'else no limit).',
)


RUN_TEMPLATE_RUNTIME_CONFIGURATION_DEFAULT = typer.Option(
    None, help='runtime configuration of data integration block runs.'
)


CLEAN_LOGS_PROJECT_PATH_DEFAULT = typer.Argument(
    ..., help='path of the MageML project to clean old logs.'
)


CLEAN_LOGS_PIPELINE_UUID_DEFAULT = typer.Option(None, help='uuid of the pipeline to clean.')


CLEAN_VARIABLES_PROJECT_PATH_DEFAULT = typer.Argument(
    ..., help='path of the MageML project to clean variables.'
)


CLEAN_VARIABLES_PIPELINE_UUID_DEFAULT = typer.Option(None, help='uuid of the pipeline to clean.')


CLEAN_VARIABLES_OLDER_THAN_DEFAULT = typer.Option(
    None, help='remove stored outputs older than this, such as 12h or 7d (0d removes all); '
    'the project\'s variables_retention_period by default.',
)


CLEAN_VARIABLES_DRY_RUN_DEFAULT = typer.Option(
    False, help='list what would be removed, with sizes, and remove nothing.',
)


CREATE_SPARK_CLUSTER_PROJECT_PATH_DEFAULT = typer.Argument(
    ..., help='path of the MageML project that contains the EMR config.'
)


@app.command()
def init(
    project_path: str = INIT_PROJECT_PATH_DEFAULT,
    project_type: Union[str, None] = INIT_PROJECT_TYPE_DEFAULT,
    cluster_type: str = INIT_CLUSTER_TYPE_DEFAULT,
    project_uuid: str = INIT_PROJECT_UUID_DEFAULT,
):
    """
    Initialize MageML project. In a folder that exists, such as the current one (mage init .),
    it creates the files a project needs and leaves the folder's own as they are.
    """
    from mage_ai.data_preparation.repo_manager import init_repo

    repo_path = os.path.normpath(os.path.join(os.getcwd(), os.path.expanduser(project_path)))
    existed = os.path.isdir(repo_path) and bool(os.listdir(repo_path))
    try:
        kept = init_repo(
            repo_path,
            project_type=project_type,
            cluster_type=cluster_type,
            project_uuid=project_uuid,
            into_existing=True,
        )
    except FileExistsError:
        # The command is alone on its line: "mage start ." and the sentence's period read as
        # "mage start ..", the parent folder (F-01).
        why = 'has a metadata.yaml: it is a project already' if os.path.isdir(repo_path) \
            else 'is a file'
        print(f'[red]{_e(repo_path)} {why}. Choose another name'
              + (', or open it:[/red]' if os.path.isdir(repo_path) else '.[/red]'))
        if os.path.isdir(repo_path):
            print(f'  mage start {_e(shlex.quote(repo_path))}')
        raise typer.Exit(code=2)
    print(f'Initialized MageML project at {_e(repo_path)}')
    if existed and kept:
        print(f'Left as they were: {_e(", ".join(kept))}')
    if '.gitignore' in (kept or []):
        missing = _missing_ignores(repo_path)
        if missing:
            print('Add these lines to .gitignore: MageML writes data, logs and secrets there.')
            print(_e('\n'.join(f'  {line}' for line in missing)))


def _missing_ignores(repo_path: str) -> list:
    """The lines of a new project's .gitignore that the folder's own file lacks."""
    from mage_ai.data_preparation import templates

    def lines(path):
        with open(path, encoding='utf-8', errors='replace') as file:
            return [line.strip() for line in file if line.strip() and line[0] != '#']

    has = {line.strip('/') for line in lines(os.path.join(repo_path, '.gitignore'))}
    template = os.path.join(os.path.dirname(templates.__file__), 'repo', '.gitignore')
    return [line for line in lines(template) if line.strip('/') not in has]


@app.command()
def start(
    project_path: str = START_PROJECT_PATH_DEFAULT,
    host: Union[str, None] = START_HOST_DEFAULT,
    port: str = START_PORT_DEFAULT,
    manage_instance: str = START_MANAGE_INSTANCE_DEFAULT,
    dbt_docs_instance: str = START_DBT_DOCS_INSTANCE_DEFAULT,
    instance_type: str = START_INSTANCE_TYPE_DEFAULT,
    project_type: str = START_PROJECT_TYPE_DEFAULT,
    cluster_type: str = START_CLUSTER_TYPE_DEFAULT,
    project_uuid: str = START_PROJECT_UUID_DEFAULT,
):
    """
    Start the MageML server and UI.
    """
    from mage_ai.settings.repo import set_repo_path

    # Set repo_path before intializing the DB so that we can get correct db_connection_url
    project_path = os.path.realpath(project_path)
    set_repo_path(project_path)

    from mage_ai.server.server import start_server
    from mage_ai.server.setup import initialize_globals

    initialize_globals()

    start_server(
        host=host,
        port=port,
        project=project_path,
        manage=manage_instance == '1',
        dbt_docs=dbt_docs_instance == '1',
        instance_type=os.getenv(ENV_VAR_INSTANCE_TYPE, instance_type),
        project_type=project_type,
        cluster_type=cluster_type,
        project_uuid=project_uuid,
    )


def _workers_ready(pipeline) -> None:
    """
    The Python workers a run needs, before its first block; in a terminal it offers to
    prepare those that are not (F-43).
    """
    from mage_ai.data_preparation import environments

    unprepared, problems = environments.check_workers(pipeline)
    for problem in problems:
        print(f'[red]{_e(problem)}[/red]')
    if not problems and unprepared and sys.stdin.isatty():
        names = ', '.join(worker.alias for worker in unprepared)
        if typer.confirm(f'Python workers not prepared: {names}. Prepare them now?',
                         default=True):
            try:
                for worker in unprepared:
                    environments.prepare(worker, log=typer.echo)
            except environments.PipelineEnvironmentError as error:
                problems.append(str(error))
                print(f'[red]{_e(error)}[/red]')
            unprepared = []
    for worker in unprepared:
        print(f'[red]{_e(environments.not_prepared(worker.alias))}[/red]')
    if problems or unprepared:
        print('[red]No block ran.[/red]')
        raise typer.Exit(code=1)


@app.command()
def run(
    project_path: str = RUN_PROJECT_PATH_DEFAULT,
    pipeline_uuid: str = RUN_PIPELINE_UUID_DEFAULT,
    test: bool = RUN_TEST_DEFAULT,
    block_uuid: Union[str, None] = RUN_BLOCK_UUID_DEFAULT,
    execution_partition: Union[str, None] = RUN_EXECUTION_PARTITION_DEFAULT,
    executor_type: Union[str, None] = RUN_EXECUTOR_TYPE_DEFAULT,
    callback_url: Union[str, None] = RUN_CALLBACK_URL_DEFAULT,
    block_run_id: Union[int, None] = RUN_BLOCK_RUN_ID_DEFAULT,
    pipeline_run_id: Union[int, None] = RUN_PIPELINE_RUN_ID_DEFAULT,
    runtime_vars: Union[str, None] = RUN_RUNTIME_VARS_DEFAULT,
    skip_sensors: bool = RUN_SKIP_SENSORS_DEFAULT,
    template_runtime_configuration: Union[str, None] = RUN_TEMPLATE_RUNTIME_CONFIGURATION_DEFAULT,
    max_parallel: Union[int, None] = RUN_MAX_PARALLEL_DEFAULT,
    clean_after_success: Union[bool, None] = RUN_CLEAN_AFTER_SUCCESS_DEFAULT,
    var: Union[List[str], None] = RUN_VAR_DEFAULT,
    record: bool = RUN_RECORD_DEFAULT,
    retry: bool = RUN_RETRY_DEFAULT,
):
    """
    Run a pipeline here, without the server: each block as it starts and ends, then the
    seconds and tests of each. Exits with 1 when a block or a test fails. Ctrl+C stops the
    block that runs, with the programs it started, and exits with 130.
    """
    from mage_ai.settings.repo import set_repo_path

    # Set repo_path before intializing the DB so that we can get correct db_connection_url
    project_path = os.path.realpath(project_path)
    if not os.path.isdir(project_path):
        print(f'[red]Project {_e(project_path)} does not exist.[/red]')
        raise typer.Exit(code=2)
    set_repo_path(project_path)

    from contextlib import nullcontext

    from mage_ai.data_preparation.contracts import ContractViolation
    from mage_ai.data_preparation.executors.executor_factory import ExecutorFactory
    from mage_ai.data_preparation.models.block.r.runtime import REnvironmentError
    from mage_ai.data_preparation.models.errors import BlockTestsFailed
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.data_preparation.sync.git_sync import get_sync_config
    from mage_ai.data_preparation.variable_manager import get_global_variables
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.models.schedules import PipelineRun
    from mage_ai.orchestration.utils.git import log_git_sync, run_git_sync
    from mage_ai.server.logger import Logger
    from mage_ai.settings import (
        SENTRY_DSN,
        SENTRY_SERVER_NAME,
        SENTRY_TRACES_SAMPLE_RATE,
    )
    from mage_ai.shared import stopping
    from mage_ai.shared.hash import merge_dict
    from mage_ai.streaming.trigger_run import MissingVariables

    logger = Logger().new_server_logger(__name__)

    sentry_dsn = SENTRY_DSN
    if sentry_dsn:
        # Sentry and New Relic are imported only when they are on (about 30 MB otherwise).
        import sentry_sdk

        sentry_sdk.init(
            sentry_dsn,
            traces_sample_rate=SENTRY_TRACES_SAMPLE_RATE,
            server_name=SENTRY_SERVER_NAME,
            # Frames of block code hold DataFrames; their values would be sent.
            include_local_variables=False,
        )
        import atexit
        atexit.register(lambda: sentry_sdk.flush(timeout=5))
    (enable_new_relic, application) = initialize_new_relic()
    run_task = nullcontext()
    if enable_new_relic:
        import newrelic.agent

        run_task = newrelic.agent.BackgroundTask(application, name='mage-run', group='Task')

    with run_task:
        sync_config = get_sync_config()
        if sync_config and sync_config.sync_on_executor_start:
            result = run_git_sync(sync_config=sync_config, setup_repo=True)
            log_git_sync(result, logger)

        runtime_variables = dict()
        try:
            if runtime_vars is not None:
                runtime_variables = parse_runtime_variables(runtime_vars)
            runtime_variables.update(parse_var_options(var))
        except ValueError as error:
            print(f'[red]{_e(error)}[/red]')
            raise typer.Exit(code=2)

        add_project_to_sys_path(project_path)
        # Initialize db_connection session before getting the pipeline in case
        # "mage_secret_var" syntax is used in the project's metadata.yaml
        db_connection.start_session()
        from mage_ai.orchestration.db.newer_database import (
            NewerDatabase,
            refuse_newer_metadata_database,
        )

        try:
            # It ran on a database a newer MageML upgraded, on a schema it did not know
            # (L-298).
            refuse_newer_metadata_database()
        except NewerDatabase as error:
            print(f'[red]{_e(str(error))}[/red]')
            raise typer.Exit(code=1)
        except Exception:
            # A database it cannot open is checked by what uses it, as before: a run that
            # does not need it still runs.
            pass
        if pipeline_uuid not in Pipeline.get_all_pipelines(project_path):
            names = sorted(Pipeline.get_all_pipelines(project_path))
            print(
                f'[red]Pipeline {_e(pipeline_uuid)} is not in project {_e(project_path)}. '
                + (f'Its pipelines: {_e(", ".join(names))}.' if names else 'It has no pipelines.')
                + '[/red]'
            )
            raise typer.Exit(code=2)
        from mage_ai.data_preparation.models.pipeline import InvalidPipelineError

        try:
            pipeline = Pipeline.get(pipeline_uuid, repo_path=project_path)
        except InvalidPipelineError as invalid:
            # A cycle printed a traceback; validate names every problem with its fix.
            print(f'[red]{_e(str(invalid))}. mage pipelines validate {_e(project_path)} '
                  f'{_e(pipeline_uuid)} lists what to change.[/red]')
            raise typer.Exit(code=2)

        from mage_ai.data_preparation.models.constants import PipelineType

        if (
            pipeline.type == PipelineType.INTEGRATION
            and pipeline_run_id is None
            and (block_uuid is None or template_runtime_configuration is None)
        ):
            # Its blocks read each stream in batches that a trigger's run sets up, with the
            # run's bookmarks: without one, the source block failed at once with an
            # UnboundLocalError (I-1057, L-210). An executor runs each block run with its
            # batch given.
            project, name = _e(project_path), _e(pipeline_uuid)
            print(
                f'[red]{name} is a data integration pipeline, and mage run does not run data '
                f'integration pipelines: the server\'s scheduler runs them stream by stream. '
                f'With the server running (mage start {project}), run one through an API '
                f'trigger:[/red]\n'
                f'  mage triggers create {project} {name} --name manual --type api '
                f'--status active\n'
                f'  mage triggers run {project} manual --pipeline {name}\n'
                f'  mage runs wait {project} <run id>'
            )
            raise typer.Exit(code=2)

        if pipeline_run_id is None:
            from mage_ai.orchestration.run_variables import (
                RunVariableError,
                check_run,
                unknown_variables,
            )

            for warning in unknown_variables(pipeline, runtime_variables):
                typer.secho(f'[WARNING] {warning}', fg='yellow', err=True)
            try:
                runtime_variables = check_run(pipeline, None, runtime_variables)
            except RunVariableError as error:
                print(f'[red]{_e(error)}[/red]')
                raise typer.Exit(code=2)
            if block_uuid is None:
                _workers_ready(pipeline)
            default_variables = get_global_variables(pipeline_uuid)
            from mage_ai.orchestration.run_variables import manual_run_defaults

            global_vars = manual_run_defaults(merge_dict(default_variables, runtime_variables))
        else:
            pipeline_run = PipelineRun.get_by_id(pipeline_run_id)
            global_vars = pipeline_run.get_variables(extra_variables=runtime_variables)

        if template_runtime_configuration is not None:
            template_runtime_configuration = json.loads(template_runtime_configuration)

        # This process only runs the pipeline: what it loaded so far stays out of the
        # garbage collector's reach, so the collection after each block scans only what the
        # blocks made (freeze_imports).
        from mage_ai.shared.processes import freeze_imports

        freeze_imports()
        # Blocks run in the project folder, as they do in triggered runs, the editor and R
        # and Rust blocks: a relative path such as data/orders.parquet is the project's, not
        # the folder mage run was started from (I-1061).
        from mage_ai.data_preparation.logging.logger import TerminalLogger
        from mage_ai.data_preparation.models.constants import ExecutorType
        from mage_ai.orchestration.fusion import block_runs_here, execute_one_block

        # Not a trigger's or another executor's, which has its block run and log records.
        by_a_person = block_run_id is None and pipeline_run_id is None \
            and callback_url is None and template_runtime_configuration is None
        if by_a_person and block_uuid is not None and pipeline.get_block(block_uuid) is None:
            typer.secho(
                f'Pipeline {pipeline_uuid} has no block {block_uuid}. Its blocks: '
                f'{", ".join(sorted(pipeline.blocks_by_uuid)) or "none"}.', fg='red', err=True)
            raise typer.Exit(code=2)
        started_in = os.getcwd()
        os.chdir(project_path)
        try:
            if block_uuid is None:
                ExecutorFactory.get_pipeline_executor(
                    pipeline,
                    execution_partition=execution_partition,
                    executor_type=executor_type,
                ).execute(
                    analyze_outputs=False,
                    global_vars=global_vars,
                    max_parallel=max_parallel,
                    pipeline_run_id=pipeline_run_id,
                    # A run the scheduler started (pipeline_run_id) has its records already.
                    record_run=record and pipeline_run_id is None,
                    run_sensors=not skip_sensors,
                    run_tests=test,
                    update_status=False,
                    retry=retry,
                )
            elif (
                by_a_person and executor_type in (None, ExecutorType.LOCAL_PYTHON.value)
                and block_runs_here(pipeline, pipeline.get_block(block_uuid))
            ):
                execute_one_block(
                    pipeline, block_uuid, global_vars=global_vars,
                    execution_partition=execution_partition, retry=retry,
                )
            else:
                executor = ExecutorFactory.get_block_executor(
                    pipeline,
                    block_uuid,
                    block_run_id=block_run_id,
                    execution_partition=execution_partition,
                    executor_type=executor_type,
                )
                if by_a_person:
                    executor.logger = TerminalLogger(block_uuid)
                executor.execute(
                    analyze_outputs=False,
                    block_run_id=block_run_id,
                    callback_url=callback_url,
                    global_vars=global_vars,
                    pipeline_run_id=pipeline_run_id,
                    template_runtime_configuration=template_runtime_configuration,
                    update_status=False,
                )
        except (REnvironmentError, ContractViolation, BlockTestsFailed, MissingVariables) as error:
            # A setup or data problem with its explanation in the message (a contract's
            # broken rules and a failed test's own traceback are printed above it), not a
            # failure of the block's code: a traceback here shows only MageML's frames.
            print(f'[red]{_e(error)}[/red]')
            print('[red]Pipeline run failed.[/red]')
            raise typer.Exit(code=1)
        except stopping.RunStopped:
            print('Pipeline run stopped with Ctrl+C before its last block.')
            raise typer.Exit(code=stopping.EXIT_CODE)
        except Exception as error:
            # The whole traceback, in plain text: the block's file and line are in it, and
            # the notes at its end name the block and what to do.
            import traceback

            traceback.print_exception(error, file=sys.stderr)
            print('[red]Pipeline run failed.[/red]')
            raise typer.Exit(code=1)
        finally:
            os.chdir(started_in)
        print('Pipeline run completed.')
        if block_uuid is None:
            _clean_or_report_outputs(pipeline, clean_after_success, execution_partition)


# A run whose outputs take less says nothing about them.
LARGE_OUTPUTS_BYTES = 1_000_000_000


def _clean_or_report_outputs(pipeline, clean: Union[bool, None],
                             partition: Union[str, None]) -> None:
    """Removes the outputs a run that succeeded stored, or says how much they take when it is
    a lot: nothing did, and they are in a hidden folder of the home (F-48)."""
    from mage_ai.data_preparation.variable_manager import VariableManager

    manager = VariableManager(variables_dir=pipeline.variables_dir)
    blocks = list(pipeline.blocks_by_uuid)
    if clean is None and pipeline.clean_after_success is True:
        clean = True
    if clean:
        removed = manager.clean_run_outputs(pipeline.uuid, blocks, partition)
        print(f'Removed the outputs the run stored ({len(removed)} folders).')
        return
    if clean is False:
        return
    size = manager.run_outputs_size(pipeline.uuid, blocks, partition)
    if size >= LARGE_OUTPUTS_BYTES:
        typer.echo(
            f'The outputs of this run take {size / 1e9:.1f} GB in '
            f'{manager.pipeline_path(pipeline.uuid)}. To remove them when a run succeeds, use '
            '--clean-after-success, or set clean_after_success: true in the pipeline\'s '
            'metadata.yaml.')


@app.command()
def clean_cached_variables(
    project_path: str = CLEAN_VARIABLES_PROJECT_PATH_DEFAULT,
    pipeline_uuid: str = CLEAN_VARIABLES_PIPELINE_UUID_DEFAULT,
    older_than: Union[str, None] = CLEAN_VARIABLES_OLDER_THAN_DEFAULT,
    dry_run: bool = CLEAN_VARIABLES_DRY_RUN_DEFAULT,
):
    """
    Remove stored block outputs: scheduled runs' partitions, and outputs of editor and
    mage run runs, older than the retention period or --older-than.
    """
    from mage_ai.settings.repo import set_repo_path

    project_path = os.path.realpath(project_path)
    set_repo_path(project_path)

    from mage_ai.data_preparation.variable_manager import clean_variables

    try:
        report = clean_variables(pipeline_uuid=pipeline_uuid, older_than=older_than,
                                 dry_run=dry_run)
    except ValueError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=2)
    print(f'{"Would remove" if dry_run else "Removed"} {len(report["removed"])} folders, '
          f'{report["bytes_removed"] / 1e6:.1f} MB.')
    if report['errors']:
        raise typer.Exit(code=1)


@app.command()
def clean_old_logs(
    project_path: str = CLEAN_LOGS_PROJECT_PATH_DEFAULT,
    pipeline_uuid: str = CLEAN_LOGS_PIPELINE_UUID_DEFAULT,
):
    """
    Remove run logs older than the project's log retention period (retention_period under
    logging_config in metadata.yaml, such as 7d), for one pipeline or all of them. Without a
    retention period nothing is removed.
    """
    from mage_ai.settings.repo import set_repo_path

    project_path = os.path.realpath(project_path)
    set_repo_path(project_path)

    from mage_ai.data_preparation.logging.logger_manager_factory import (
        LoggerManagerFactory,
    )

    LoggerManagerFactory.get_logger_manager(
        pipeline_uuid=pipeline_uuid,
    ).delete_old_logs()


@app.command()
def create_spark_cluster(
    project_path: str = CREATE_SPARK_CLUSTER_PROJECT_PATH_DEFAULT,
):
    """
    Create EMR cluster for MageML project.
    """
    from mage_ai.services.aws.emr.launcher import create_cluster

    project_path = os.path.realpath(project_path)
    create_cluster(project_path)


# The command modules register their commands on app; this order is the order
# `mage --help` lists them in.
# isort: off
import mage_ai.cli.quality  # noqa: E402,F401
import mage_ai.cli.promotions  # noqa: E402,F401
import mage_ai.cli.reports  # noqa: E402,F401
import mage_ai.cli.apps  # noqa: E402,F401
import mage_ai.cli.shares  # noqa: E402,F401
import mage_ai.cli.spark  # noqa: E402,F401
import mage_ai.cli.projects  # noqa: E402,F401
import mage_ai.cli.languages  # noqa: E402,F401
import mage_ai.cli.examples  # noqa: E402,F401
import mage_ai.cli.exports  # noqa: E402,F401
import mage_ai.cli.services  # noqa: E402,F401
import mage_ai.cli.data  # noqa: E402,F401
import mage_ai.cli.workers  # noqa: E402,F401
import mage_ai.cli.golden  # noqa: E402,F401
import mage_ai.cli.db  # noqa: E402,F401
import mage_ai.cli.storage  # noqa: E402,F401
import mage_ai.cli.feature_stores  # noqa: E402,F401
import mage_ai.cli.help  # noqa: E402,F401
import mage_ai.cli.triggers  # noqa: E402,F401
import mage_ai.cli.secret_commands  # noqa: E402,F401
import mage_ai.cli.variable_commands  # noqa: E402,F401
import mage_ai.cli.backfills  # noqa: E402,F401
import mage_ai.cli.runs  # noqa: E402,F401
import mage_ai.cli.system  # noqa: E402,F401
import mage_ai.cli.agents  # noqa: E402,F401
import mage_ai.cli.outputs  # noqa: E402,F401
# isort: on

if __name__ == '__main__':
    app()
