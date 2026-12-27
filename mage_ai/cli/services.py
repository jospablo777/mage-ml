"""
Exported services: checks, tests, builds, runs, deploys, models, calls, logs and rollbacks.
"""
import os
from typing import List, Union

import typer

from mage_ai.cli.app import PROJECT_OPTION_HELP, OrderCommands, app
from mage_ai.cli.exports import EXPORT_PLATFORM, EXPORT_PUSH, _echo_image_size

service_app = typer.Typer(
    cls=OrderCommands,
    help='Services saved in the project (services/<name>/): create, check, build, export.',
    pretty_exceptions_show_locals=False,
)


app.add_typer(service_app, name='service')


def _use_project(project: str) -> str:
    """
    The project's absolute path, set as the project of this process. The commands took the
    current folder for it: with --project they read another project's trigger database, and
    a relative path was lost once a worker started in the project.
    """
    from mage_ai.settings.repo import set_repo_path

    project = os.path.realpath(project)
    if os.path.isdir(project):
        set_repo_path(project)
    return project


SERVICE_PROJECT = typer.Option('.', '--project', '-p', callback=_use_project,
                               help=PROJECT_OPTION_HELP)


def _service_error(error: Exception) -> None:
    problems = getattr(error, 'problems', None) or [str(error)]
    for problem in problems:
        typer.echo(f'  - {problem}' if len(problems) > 1 else problem, err=True)
    raise typer.Exit(code=1)


@service_app.command('list')
def service_list(
    project: str = SERVICE_PROJECT,
    env: Union[str, None] = typer.Option(
        None, '--env', help='only the services that define this environment.'),
    as_json: bool = typer.Option(False, '--json', help='as JSON, for CI.'),
):
    """The project's services, their pipelines and where each is saved."""
    import json

    from mage_ai.pipeline_services import ci, definitions

    if env:
        try:
            plan = ci.environment_plan(project, env)
        except definitions.DefinitionError as error:
            _service_error(error)
        if as_json:
            typer.echo(json.dumps(plan))
        else:
            for item in plan:
                typer.echo(f'{item["service"]}  {env}  {item["target"]}')
        return
    try:
        saved = definitions.load_definitions(project)
    except definitions.DefinitionError as error:
        _service_error(error)
    if not saved:
        typer.echo(
            'No services yet. Create one with: mage service new <name> --pipelines <uuid>',
        )
        return
    for name, value in saved.items():
        where = definitions.location(project, name)
        typer.echo(f'{name}  {", ".join(value["pipelines"])}  ({where})')


@service_app.command('new')
def service_new(
    name: str = typer.Argument(..., help='service name: lowercase letters, digits and -.'),
    pipelines: str = typer.Option(..., '--pipelines', help='pipeline uuids, separated by commas.'),
    description: str = typer.Option('', help='what the service does.'),
    project: str = SERVICE_PROJECT,
):
    """Creates services/<name>/ with service.yaml and a dev environment."""
    from mage_ai.pipeline_services import definitions, lifecycle

    try:
        written = lifecycle.new(
            project, name, [p.strip() for p in pipelines.split(',') if p.strip()], description,
        )
    except definitions.DefinitionError as error:
        _service_error(error)
    for path in written:
        typer.echo(f'Wrote {os.path.relpath(path, project)}')
    typer.echo(f'Next: mage service check {name}')


@service_app.command('check')
def service_check(
    name: Union[str, None] = typer.Argument(None),
    project: str = SERVICE_PROJECT,
    affected: bool = typer.Option(
        False, '--affected', help='check the services that changed files touch, for CI.',
    ),
    base: str = typer.Option(
        'origin/main', '--base', help='with --affected, the Git ref the changes are against.',
    ),
    locked: bool = typer.Option(
        False, '--locked', help='also fail when service.lock is not the build\'s, for CI.',
    ),
    tests: bool = typer.Option(
        False, '--tests', help='also run the service tests, as deploy does first.',
    ),
):
    """What would stop the service from building, and what to know about it."""
    import subprocess

    from mage_ai.pipeline_services import definitions, export, lifecycle

    if affected:
        try:
            paths = lifecycle.changed_paths(project, base)
        except subprocess.CalledProcessError as error:
            typer.echo(f'Git could not list the changes since {base}: '
                       f'{(error.stderr or "").strip()}', err=True)
            raise typer.Exit(code=1)
        names = lifecycle.affected(project, paths)
        if not names:
            typer.echo(f'No service is affected by the changes since {base}.')
            return
        typer.echo(f'Affected: {", ".join(names)}')
    elif name:
        names = [name]
    else:
        typer.echo('Name a service, or pass --affected.', err=True)
        raise typer.Exit(code=1)

    failed = False
    for service in names:
        result = lifecycle.check(project, service)
        if not result.ok:
            failed = True
            typer.echo(f'{service} cannot be built:', err=True)
            for problem in result.problems:
                typer.echo(f'  - {problem}', err=True)
            continue
        typer.echo(result.report)
        if tests and not _run_service_tests(project, service):
            failed = True
            continue
        if locked:
            before = lifecycle.read_lock(project, service)
            try:
                lifecycle.build(project, service)
            except (definitions.DefinitionError, export.ExportError) as error:
                failed = True
                typer.echo(f'{service} does not build: {error}', err=True)
                continue
            if lifecycle.read_lock(project, service) != before:
                failed = True
                typer.echo(f'{service}: service.lock is not the build\'s. Run mage service '
                           f'build {service} and commit services/{service}/service.lock.',
                           err=True)
                continue
            typer.echo(f'{service} is ready to build, with its lock committed.')
            continue
        typer.echo(f'{service} is ready to build. Try it here with mage service run '
                   f'{service} and mage service call {service}; deploy it with mage service '
                   f'deploy {service} --env <env>.')
    if failed:
        raise typer.Exit(code=1)


ALLOW_BREAKING = typer.Option(
    None, '--allow-breaking', metavar='REASON',
    help='accept a change to a declared output that breaks its consumers; the reason is '
         'recorded in service.lock.',
)


def _run_service_tests(project: str, name: str) -> bool:
    """Prints each sample test; True when all pass."""
    from mage_ai.pipeline_services import lifecycle

    results = lifecycle.test(project, name)
    if not results:
        typer.echo(f'{name} has no tests: save samples for its streams (the Samples tab).')
        return True
    for result in results:
        mark = 'passed' if result.ok else 'failed'
        typer.echo(f'{result.pipeline} · {result.sample} ({result.messages} messages) → '
                   f'{result.block}: {mark} in {result.seconds * 1000:.0f} ms')
        if not result.ok:
            typer.echo(f'  {result.error}', err=True)
    failed = sum(1 for r in results if not r.ok)
    typer.echo(f'{len(results) - failed} of {len(results)} tests passed.')
    return failed == 0


@service_app.command('test')
def service_test(
    name: str = typer.Argument(...),
    project: str = SERVICE_PROJECT,
):
    """Runs the service's stream samples through its blocks, as deploy does first."""
    from mage_ai.pipeline_services import definitions

    try:
        passed = _run_service_tests(project, name)
    except definitions.DefinitionError as error:
        _service_error(error)
    if not passed:
        raise typer.Exit(code=1)


@service_app.command('build')
def service_build(
    name: str = typer.Argument(...),
    project: str = SERVICE_PROJECT,
    image: bool = typer.Option(False, '--image', help='also build the Docker image.'),
    tag: Union[str, None] = typer.Option(None, help='image tag; defaults to the service name.'),
    platform: Union[str, None] = EXPORT_PLATFORM,
    push: bool = EXPORT_PUSH,
    allow_breaking: Union[str, None] = ALLOW_BREAKING,
):
    """Writes the build to .mage/build/<name>/ and updates services/<name>/service.lock."""
    from mage_ai.pipeline_services import definitions, export, lifecycle

    try:
        box = lifecycle.build(project, name, allow_breaking=allow_breaking)
    except (definitions.DefinitionError, export.ExportError) as error:
        _service_error(error)
    typer.echo(f'Build: {os.path.relpath(box, project)}')
    typer.echo(f'Lock: {os.path.relpath(lifecycle.lock_path(project, name), project)} '
               '(commit it)')
    if push and not image:
        typer.echo('--push needs --image.', err=True)
        raise typer.Exit(code=1)
    if image:
        # The service's platforms, unless --platform names others.
        platforms = (platform.split(',') if platform
                     else definitions.load_definition(project, name).get('platforms') or None)
        try:
            export.build_image(box, tag or name, platforms=platforms, push=push)
        except export.ExportError as error:
            _service_error(error)
        _echo_image_size(project, name, tag or name, box)
        typer.echo(f'Image {tag or name} is {"pushed" if push else "built"}.')


@service_app.command('run')
def service_run(
    name: str = typer.Argument(...),
    project: str = SERVICE_PROJECT,
    env: str = typer.Option('dev', '--env', help='the environment whose values to use.'),
    port: int = typer.Option(6790, help='the port of the service API.'),
    reload: bool = typer.Option(
        False, '--reload', help='start it again, from a new build, when its files change.'),
):
    """Runs the service on this machine's engine, without Docker, until Ctrl+C."""
    import socket

    from mage_ai.pipeline_services import definitions, engine, export, local_run

    try:
        saved = definitions.load_definition(project, name)
    except definitions.DefinitionError:
        # The build below says what is wrong with the definition.
        saved = {}
    if saved.get('engine') == 'spark':
        _run_spark_service(project, name, env, saved['pipelines'][0])
        return
    with socket.socket() as probe:
        try:
            probe.bind(('127.0.0.1', port))
        except OSError:
            typer.echo(f'Port {port} is in use on this machine; pass another with --port.',
                       err=True)
            raise typer.Exit(code=1)
    if reload:
        try:
            engine.engine_path()
        except engine.EngineNotFound as error:
            typer.echo(str(error), err=True)
            raise typer.Exit(code=1)

        def start():
            run = local_run.prepare(project, name, environment=env, port=port)
            for note in run.notes:
                typer.echo(note, err=True)
            typer.echo(f'Service {name} on http://127.0.0.1:{port} (environment {env}); '
                       'it starts again when its files change.')
            return run

        raise typer.Exit(code=local_run.run_with_reload(project, start, typer.echo))
    try:
        run = local_run.prepare(project, name, environment=env, port=port)
    except (definitions.DefinitionError, export.ExportError) as error:
        _service_error(error)
    except (engine.EngineNotFound, local_run.LocalRunError) as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    for note in run.notes:
        typer.echo(note, err=True)
    if run.missing:
        typer.echo(
            f'Not set: {", ".join(run.missing)}. Add them to '
            f'services/{name}/.env.{env} (git-ignored) or the environment.',
            err=True,
        )
    typer.echo(f'Service {name} on http://127.0.0.1:{run.port} (environment {env}).')
    typer.echo(f'API token: in {os.path.relpath(run.token_file, project)}, readable by you only.')
    typer.echo('Stop with Ctrl+C.')
    raise typer.Exit(code=local_run.supervise(run.command, run.env))


def _run_spark_service(project: str, name: str, env: str, pipeline_uuid: str) -> None:
    """A Spark service runs its stream on the environment's Spark, from this machine."""
    from mage_ai.cli.spark import run_on_spark
    from mage_ai.pipeline_services import local_run

    try:
        values = local_run.environment_values(project, name, env)
    except local_run.LocalRunError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    missing = [k for k in ('MAGE_SPARK_REMOTE', 'MAGE_SPARK_CHECKPOINT') if not values.get(k)]
    if missing:
        typer.echo(f'{name} runs on Spark: set {" and ".join(missing)} in environments/'
                   f'{env}.yaml (variables).', err=True)
        raise typer.Exit(code=1)
    typer.echo(f'{name} runs {pipeline_uuid} on {values["MAGE_SPARK_REMOTE"]} (environment '
               f'{env}); Ctrl+C stops it, and the next run continues from the checkpoint.')
    run_on_spark(os.path.realpath(project), pipeline_uuid, values['MAGE_SPARK_REMOTE'],
                 values['MAGE_SPARK_CHECKPOINT'], dict(os.environ, **values))


DEPLOY_ENV = typer.Option(..., '--env', help='the environment to deploy to.')


def _deploy_target(project: str, name: str, env: str):
    """The environment's deploy target: Docker (the default), Kubernetes or Code Engine."""
    from mage_ai.pipeline_services import code_engine, deploy, kubernetes, local_run

    try:
        settings = local_run.environment_settings(project, name, env)
        target = settings.get('target', 'docker')
        if target == 'docker':
            return deploy.DockerTarget(), settings
        if target == 'kubernetes':
            return kubernetes.KubernetesTarget(settings, environment=env), settings
        if target == 'code_engine':
            return code_engine.CodeEngineTarget(settings, environment=env), settings
    except (local_run.LocalRunError, deploy.DeployError) as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    typer.echo(
        f'Environment {env} deploys to {target}; mage service deploy supports docker, '
        f'kubernetes and code_engine. Use the build context (mage service export {name}) '
        'and its deploy/ files.',
        err=True,
    )
    raise typer.Exit(code=1)


@service_app.command('deploy')
def service_deploy(
    name: str = typer.Argument(...),
    env: str = DEPLOY_ENV,
    project: str = SERVICE_PROJECT,
    timeout: int = typer.Option(120, help='seconds to wait for the service to be healthy.'),
    allow_uncommitted: Union[str, None] = typer.Option(
        None, '--allow-uncommitted', metavar='REASON',
        help='deploy uncommitted changes; the reason is recorded on the deployment.',
    ),
    if_changed: bool = typer.Option(
        False, '--if-changed',
        help='do nothing when the environment already runs this lock with these values.',
    ),
    from_env: Union[str, None] = typer.Option(
        None, '--from', metavar='ENV',
        help='promote: deploy the image ENV runs, tested there, without building.',
    ),
    allow_breaking: Union[str, None] = ALLOW_BREAKING,
    skip_tests: Union[str, None] = typer.Option(
        None, '--skip-tests', metavar='REASON',
        help='deploy without running the service tests; the reason is recorded.',
    ),
    savepoint: bool = typer.Option(
        True, '--savepoint/--no-savepoint',
        help='take a savepoint of the running deployment\'s Kafka streams first.',
    ),
):
    """Builds, deploys to the environment's target, waits for health, rolls back on failure."""
    from datetime import datetime, timezone

    from mage_ai.pipeline_services import (
        definitions,
        deploy,
        export,
        lifecycle,
        local_run,
    )

    if from_env == env:
        typer.echo('--from names another environment than --env.', err=True)
        raise typer.Exit(code=1)
    target, settings = _deploy_target(project, name, env)
    on_cluster = settings.get('target') in ('kubernetes', 'code_engine')
    try:
        spark = definitions.load_definition(project, name)['engine'] == 'spark'
    except definitions.DefinitionError:
        # The check below says what is wrong with the definition.
        spark = False
    try:
        if from_env:
            source_target, _ = _deploy_target(project, name, from_env)
            source = source_target.inspect(name, from_env)
            if source is None or source.state != 'running' or not source.image:
                raise deploy.DeployError(
                    f'{name} is not running in {from_env}, so there is nothing to promote.')
            box, lock_sha, commit = None, source.lock, source.commit
            recorded = dict(promoted_from=from_env)
        else:
            result = lifecycle.check(project, name)
            if not result.ok:
                typer.echo(f'{name} cannot be built:', err=True)
                for problem in result.problems:
                    typer.echo(f'  - {problem}', err=True)
                raise typer.Exit(code=1)
            # Nothing unchecked ships: the tests first, or a recorded reason.
            if not skip_tests and not _run_service_tests(project, name):
                typer.echo(f'{name} is not deployed: fix the failing tests, or deploy with '
                           '--skip-tests "<reason>".', err=True)
                raise typer.Exit(code=1)
            box = lifecycle.build(project, name, allow_breaking=allow_breaking)
            _refuse_uncommitted(project, name, result.capture, allow_uncommitted)
            lock_sha = str((lifecycle.read_lock(project, name) or {}).get('manifest_sha256', ''))
            commit = deploy.git_commit(project)
            recorded = {'reason': allow_uncommitted} if allow_uncommitted else {}
            if skip_tests:
                recorded['tests_skipped'] = skip_tests
        values = local_run.environment_values(project, name, env)
        if spark:
            missing = [k for k in ('MAGE_SPARK_REMOTE', 'MAGE_SPARK_CHECKPOINT')
                       if not values.get(k)]
            if missing:
                raise deploy.DeployError(
                    f'{name} runs on Spark: set {" and ".join(missing)} in environments/'
                    f'{env}.yaml (variables), the Spark Connect server (sc://host:15002) and '
                    'a durable checkpoint location.'
                )
        # The token stays the same across deploys from any machine: the environment's, this
        # machine's, or the one the deployment runs with.
        token_path = deploy.token_file(project, name, env)
        given = values.get('MAGE_SERVICE_TOKEN')
        if not given and not (
            token_path.is_file() and token_path.read_text(encoding='utf-8').strip()
        ):
            given = target.current_token(name, env)
        values['MAGE_SERVICE_TOKEN'] = local_run.service_token(token_path, given)
        labels = dict(commit=commit, lock=lock_sha, values=deploy.values_digest(values),
                      **recorded)
        if if_changed:
            current = target.inspect(name, env)
            if current is not None and current.state == 'running' \
                    and current.lock == lock_sha and current.values == labels['values']:
                typer.echo(f'{name} in {env} already runs this lock with these values.')
                return
        digest = lock_sha[:12] or 'latest'
        image = target.image(name, digest) if on_cluster else f'mage-{name}:{digest}'
        if from_env:
            if image != source.image:
                deploy.copy_image(source.image, image, push=on_cluster)
        elif on_cluster:
            for note in target.publish(box, image, export.build_image):
                typer.echo(note, err=True)
        else:
            export.build_image(box, image)
    except (definitions.DefinitionError, export.ExportError, local_run.LocalRunError) as error:
        _service_error(error)
    except deploy.DeployError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    port = int(settings.get('port') or 6800)
    # The version before can start again from its streams' state as it was.
    # A Spark stream keeps its positions in its checkpoint, which Spark takes over.
    savepoint_name = f'deploy-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}' \
        if savepoint and not spark else None
    try:
        if on_cluster:
            deployment = target.deploy(name, env, image, values, labels, timeout=timeout,
                                       savepoint=savepoint_name)
        else:
            deployment = target.deploy(name, env, image, port, values, labels=labels,
                                       timeout=timeout, savepoint=savepoint_name,
                                       network=settings.get('network'))
    except deploy.DeployError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    if settings.get('target') == 'kubernetes':
        where = f'deployment/mage-{name}-{env} in {target.context}, namespace {target.namespace}'
    elif settings.get('target') == 'code_engine':
        where = target.api_url(name, env)
    else:
        where = f'http://127.0.0.1:{port}'
    promoted = f', promoted from {from_env}' if from_env else ''
    if spark:
        typer.echo(f'{name} runs in {env} on Spark at {values["MAGE_SPARK_REMOTE"]}, its '
                   f'query watched by {deployment.image}{promoted}; health on {where}/healthz.')
        return
    typer.echo(f'{name} runs in {env} on {where} ({deployment.image}{promoted}).')
    for note in getattr(deployment, 'savepoint_notes', None) or []:
        typer.echo(f'Savepoint: {note}.')
    if getattr(deployment, 'savepoints', None):
        typer.echo(
            f'Savepoint {savepoint_name} of {", ".join(deployment.savepoints)} was taken before; '
            f'start the previous version from it with '
            f'MAGE_SERVICE_START_FROM_SAVEPOINT={savepoint_name}.'
        )
    typer.echo(f'API token: in {os.path.relpath(deploy.token_file(project, name, env), project)}.')


def _refuse_uncommitted(project: str, name: str, captured, reason: Union[str, None]) -> None:
    """What runs must be a commit: uncommitted inputs stop a deploy unless a reason is given."""
    from mage_ai.pipeline_services import lifecycle

    paths = lifecycle.uncommitted_inputs(project, name, captured)
    if paths is None:
        typer.echo('The project is not in a Git repository, so the deployment records no '
                   'commit.', err=True)
        return
    if not paths or reason:
        return
    lock = os.path.relpath(lifecycle.lock_path(project, name), project)
    typer.echo(f'{name} has uncommitted changes:', err=True)
    for path in paths[:20]:
        note = ' (the build updated it)' if path == lock else ''
        typer.echo(f'  {path}{note}', err=True)
    if len(paths) > 20:
        typer.echo(f'  and {len(paths) - 20} more', err=True)
    typer.echo('Commit them, or deploy anyway with --allow-uncommitted "<reason>"; the '
               'reason is recorded on the deployment.', err=True)
    raise typer.Exit(code=1)


@service_app.command('models')
def service_models(
    name: str = typer.Argument(...),
    project: str = SERVICE_PROJECT,
):
    """Each model of the service: the version built, the registry's now, its challengers."""
    from mage_ai.pipeline_services import definitions, lifecycle

    try:
        rows = lifecycle.models_status(project, name)
    except definitions.DefinitionError as error:
        _service_error(error)
    if not rows:
        typer.echo(f'{name} embeds no models.')
        return
    for row in rows:
        line = (f"{row['name']}: {row['uri']}, built {row['built'] or '-'}, registry "
                f"{row['registry'] or '-'}")
        if row['status'] == 'moved':
            line += (f" (moved: `mage service promote {name} --model {row['name']}` "
                     'rebuilds with it)')
        typer.echo(line)
        for challenger in row['challengers']:
            typer.echo(f"  challenger {challenger['name']}: {challenger['uri']}, version "
                       f"{challenger['version'] or '-'}")
        if row.get('problem'):
            typer.echo(f"  the registry did not answer: {row['problem']}", err=True)


@service_app.command('promote')
def service_promote(
    name: str = typer.Argument(...),
    model: str = typer.Option(..., '--model', help='the model, by its name in service.yaml.'),
    challenger: Union[str, None] = typer.Option(
        None, '--challenger', help="promote this challenger's version."),
    version: Union[str, None] = typer.Option(None, '--version', help='promote this version.'),
    move_alias: bool = typer.Option(
        False, '--move-alias', help="move the uri's alias to the version in the registry."),
    reason: Union[str, None] = typer.Option(None, '--reason', help='recorded with it.'),
    env: Union[str, None] = typer.Option(
        None, '--env', help='then build, test and deploy to this environment.'),
    project: str = SERVICE_PROJECT,
):
    """
    Makes a model version the one the service embeds, records who did it and when in
    services/<name>/promotions.yaml, and with --env deploys it (with the checks and the
    rollback of `mage service deploy`).
    """
    from mage_ai.pipeline_services import definitions, lifecycle

    try:
        record = lifecycle.promote(project, name, model, challenger=challenger, version=version,
                                   move_alias=move_alias, reason=reason)
    except definitions.DefinitionError as error:
        _service_error(error)
    typer.echo(f"{model}: version {record['from_version'] or '-'} to {record['to_version']} "
               f"({record['how']}), recorded in services/{name}/{lifecycle.PROMOTIONS_FILE}.")
    if env is None:
        typer.echo(f'Deploy it with `mage service deploy {name} --env <environment>`.')
        return
    service_deploy(name=name, env=env, project=project, timeout=120, allow_uncommitted=(
        f"promote {model} to version {record['to_version']}"), if_changed=False,
        from_env=None, allow_breaking=None, skip_tests=None)


@service_app.command('status')
def service_status(
    name: Union[str, None] = typer.Argument(None),
    project: str = SERVICE_PROJECT,
):
    """Per environment: what runs, its health, and whether it is the repository version."""
    from mage_ai.pipeline_services import deploy, lifecycle

    deployments, problems = deploy.deployments(project, name)
    for problem in problems:
        typer.echo(f'Could not read {problem}', err=True)
    if not deployments:
        typer.echo('No deployment found.' if not name else f'{name} is not deployed.')
        return
    for item in deployments:
        lock = (lifecycle.read_lock(project, item.service) or {}).get('manifest_sha256')
        commit = item.commit[:12] if item.commit else 'unknown commit'
        reason = f'  uncommitted: {item.reason}' if item.reason else ''
        if item.promoted_from:
            reason += f'  promoted from {item.promoted_from}'
        typer.echo(f'{item.service}  {item.environment}  {item.drift(lock)}  '
                   f'{item.image}  {commit}{reason}')


SERVICE_ENV = typer.Option(
    None, '--env', help='a deployed environment; without it, the local `mage service run`.',
)


def _service_endpoint(project: str, name: str, env: Union[str, None]):
    from mage_ai.pipeline_services import client, deploy

    target = _deploy_target(project, name, env)[0] if env else None
    try:
        return client.endpoint(project, name, env, target=target)
    except (client.ClientError, deploy.DeployError) as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)


@service_app.command('runs')
def service_runs(
    name: str = typer.Argument(...),
    env: Union[str, None] = SERVICE_ENV,
    project: str = SERVICE_PROJECT,
    pipeline: Union[str, None] = typer.Option(None, help='only this pipeline\'s runs.'),
    status: Union[str, None] = typer.Option(
        None, help='queued, running, completed, failed or cancelled.'),
    limit: int = typer.Option(20, help='the most recent runs to show.'),
):
    """The service's latest runs: status, source, duration and error."""
    from mage_ai.pipeline_services import client

    api = _service_endpoint(project, name, env)
    try:
        items = client.runs(api, pipeline=pipeline, status=status, limit=limit)
    except client.ClientError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    finally:
        api.close()
    typer.echo(client.runs_table(items) if items else 'No runs.')


CALL_VARIABLES = typer.Option(
    [], '--var', metavar='KEY=VALUE', help='a run variable (JSON values allowed); repeatable.')


@service_app.command('call')
def service_call(
    name: str = typer.Argument(...),
    pipeline: Union[str, None] = typer.Argument(
        None, help='the pipeline; optional when the service has one.'),
    env: Union[str, None] = SERVICE_ENV,
    project: str = SERVICE_PROJECT,
    variables: List[str] = CALL_VARIABLES,
    block: Union[str, None] = typer.Option(
        None, help='the block whose output to print; the last one with an output by default.'),
    wait: int = typer.Option(120, help='seconds to wait for the run.'),
):
    """Runs a pipeline of the service and prints each block's status and the result."""
    import json

    from mage_ai.pipeline_services import client

    values = {}
    for item in variables:
        key, separator, text = item.partition('=')
        if not separator or not key:
            typer.echo(f'--var {item}: write KEY=VALUE.', err=True)
            raise typer.Exit(code=1)
        try:
            values[key] = json.loads(text)
        except ValueError:
            values[key] = text
    api = _service_endpoint(project, name, env)
    try:
        run = client.call(api, pipeline, values, wait=wait)
        for item in run.get('blocks') or []:
            duration = item.get('duration_ms')
            took = f' in {duration / 1000:.2f} s' if duration is not None else ''
            typer.echo(f'{item["block"]}: {item["status"]}{took}')
            if item.get('error'):
                typer.echo(f'  {item["error"]}', err=True)
        typer.echo(f'Run {run["id"]} {run["status"]}.')
        if run['status'] != 'completed':
            if run.get('error'):
                typer.echo(run['error'], err=True)
            typer.echo(f'Its log: mage service logs {name} --run {run["id"]}'
                       + (f' --env {env}' if env else ''), err=True)
            raise typer.Exit(code=1)
        found = client.result(api, run, block)
        if found is not None:
            typer.echo(f'Output of {found[0]}:')
            typer.echo(json.dumps(found[1], indent=2, default=str))
    except client.ClientError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    finally:
        api.close()


@service_app.command('rollout')
def service_rollout(
    name: str = typer.Argument(...),
    action: str = typer.Argument(
        'status', help='status, or pause, resume, promote or rollback.'),
    model: Union[str, None] = typer.Argument(None, help='the model; every one for status.'),
    env: Union[str, None] = SERVICE_ENV,
    project: str = SERVICE_PROJECT,
):
    """A model rollout's state, or pause, resume, promote or roll it back."""
    import getpass

    from mage_ai.pipeline_services import client

    api = _service_endpoint(project, name, env)
    try:
        if action == 'status':
            items = [r for r in client.rollouts(api) if model is None or r['model'] == model]
            if not items:
                typer.echo('No rollout.' if model is None else f'Model {model} has no rollout.')
                return
        else:
            if model is None:
                typer.echo(f'{action} needs the model: mage service rollout {name} {action} '
                           '<model>.', err=True)
                raise typer.Exit(code=2)
            state = client.rollout_action(api, model, action, getpass.getuser())
            items = [dict(model=model, state=state)]
        for line in client.rollout_lines(items):
            typer.echo(line)
    except client.ClientError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    finally:
        api.close()


@service_app.command('logs')
def service_logs(
    name: str = typer.Argument(...),
    env: Union[str, None] = SERVICE_ENV,
    project: str = SERVICE_PROJECT,
    run: Union[str, None] = typer.Option(None, '--run', help='the run; the latest by default.'),
    block: Union[str, None] = typer.Option(None, help='only this block\'s lines.'),
    tail: Union[int, None] = typer.Option(None, help='only the last lines.'),
    engine_log: bool = typer.Option(
        False, '--engine', help='the engine\'s own log (start-up, schedules, streams).'),
    follow: bool = typer.Option(False, '--follow', '-f', help='with --engine, keep printing.'),
):
    """A run's log, or with --engine the deployed engine's own log."""
    import subprocess

    from mage_ai.pipeline_services import client, deploy

    if engine_log:
        if env is None:
            typer.echo('The engine of `mage service run` logs to its terminal; --engine needs '
                       '--env.', err=True)
            raise typer.Exit(code=1)
        try:
            command = _deploy_target(project, name, env)[0].log_command(
                name, env, tail=tail or 200, follow=follow)
        except deploy.DeployError as error:
            typer.echo(str(error), err=True)
            raise typer.Exit(code=1)
        try:
            raise typer.Exit(code=subprocess.run(command).returncode)
        except KeyboardInterrupt:
            raise typer.Exit(code=0)
    api = _service_endpoint(project, name, env)
    try:
        text = client.run_log(api, run_id=run, block=block, tail=tail)
    except client.ClientError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    finally:
        api.close()
    typer.echo(text.rstrip('\n') if text.strip() else 'The run logged nothing.')


@service_app.command('diff')
def service_diff(
    name: str = typer.Argument(...),
    env: str = DEPLOY_ENV,
    project: str = SERVICE_PROJECT,
):
    """The service's files the repository changed since the deployed commit."""
    import subprocess

    from mage_ai.pipeline_services import lifecycle

    target, _ = _deploy_target(project, name, env)
    deployment = target.inspect(name, env)
    if deployment is None:
        typer.echo(f'{name} is not deployed in {env}.', err=True)
        raise typer.Exit(code=1)
    commit = deployment.commit.replace('+dirty', '')
    if not commit:
        typer.echo('The deployment has no commit label.', err=True)
        raise typer.Exit(code=1)
    try:
        paths = lifecycle.changed_paths(project, commit)
    except subprocess.CalledProcessError as error:
        typer.echo(f'Git could not compare with {commit}: {(error.stderr or "").strip()}',
                   err=True)
        raise typer.Exit(code=1)
    inputs = lifecycle.service_inputs(project, name, lifecycle.capture(project, name))
    changed = [
        path for path in paths
        if any(path == item or path.startswith(item.rstrip('/') + '/') for item in inputs)
    ]
    dirty = ' (deployed with uncommitted changes)' if '+dirty' in deployment.commit else ''
    if not changed:
        typer.echo(f'No change to {name} since the deployed commit {commit[:12]}{dirty}.')
        return
    typer.echo(f'Changed since the deployed commit {commit[:12]}{dirty}:')
    for path in changed:
        typer.echo(f'  {path}')


@service_app.command('rollback')
def service_rollback(
    name: str = typer.Argument(...),
    env: str = DEPLOY_ENV,
    project: str = SERVICE_PROJECT,
):
    """Runs the previous deployment of the environment again."""
    from mage_ai.pipeline_services import deploy

    target, _ = _deploy_target(project, name, env)
    try:
        deployment = target.rollback(name, env)
    except deploy.DeployError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    typer.echo(f'{name} in {env} runs {deployment.image} again.')


CI_DEPLOY_RULES = typer.Option(
    [], '--deploy', metavar='ENV=BRANCH|ENV=tag:PREFIX*',
    help='deploy the services that define ENV on a push to BRANCH or a tag; repeatable.',
)


CI_PROMOTIONS = typer.Option(
    [], '--promote', metavar='ENV=SOURCE',
    help='ENV\'s rule deploys the image SOURCE runs instead of building; repeatable.',
)


@service_app.command('ci')
def service_ci(
    project: str = SERVICE_PROJECT,
    deploy_rules: List[str] = CI_DEPLOY_RULES,
    promotions: List[str] = CI_PROMOTIONS,
    force: bool = typer.Option(False, help='replace the workflow.'),
):
    """Writes a GitHub Actions workflow that checks pull requests and deploys by rule."""
    from mage_ai.pipeline_services import ci

    try:
        rules = [ci.parse_rule(text) for text in deploy_rules]
        ci.apply_promotions(rules, promotions)
        path = ci.write(project, rules, force=force)
    except ci.CiError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1)
    typer.echo(f'Wrote {path}.')
    typer.echo('Pull requests check the services they change.')
    for rule in rules:
        what = f'the image {rule.source} runs' if rule.source else 'a build'
        typer.echo(f'{rule.environment}: deploys {what} {rule.when}; set its secrets in '
                   f'Settings > Environments > {rule.environment} (see the comments in the '
                   'workflow).')


@service_app.command('export')
def service_export(
    name: str = typer.Argument(...),
    out: str = typer.Option(..., '--out', '-o', help='folder for the build context.'),
    force: bool = typer.Option(False, help='replace a non-empty folder.'),
    project: str = SERVICE_PROJECT,
):
    """Writes the build context to a folder, for a team that builds elsewhere."""
    from mage_ai.pipeline_services import definitions, export, lifecycle

    try:
        out_dir = lifecycle.export_to(project, name, out, force=force)
    except (definitions.DefinitionError, export.ExportError) as error:
        _service_error(error)
    typer.echo(f'Build context: {out_dir}')


@service_app.command('migrate')
def service_migrate(project: str = SERVICE_PROJECT):
    """Moves the services of pipeline_services.yaml to their own folders."""
    from mage_ai.pipeline_services import definitions

    try:
        moved = definitions.migrate(project)
    except definitions.DefinitionError as error:
        _service_error(error)
    if not moved:
        typer.echo('Nothing to move: every service already has its folder.')
    for name in moved:
        typer.echo(f'Moved {name} to services/{name}/service.yaml')
