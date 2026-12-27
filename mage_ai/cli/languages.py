"""R and Rust in a project: environments, packages and crates, builds."""
import os
from typing import List, Optional

import typer
from rich import print

from mage_ai.cli.app import PROJECT_OPTION_HELP, OrderCommands, _e, app

r_app = typer.Typer(
    cls=OrderCommands,
    help='Manage the rv environment that R blocks run in.',
    pretty_exceptions_show_locals=False,
)


app.add_typer(r_app, name='r')


R_PROJECT_PATH_DEFAULT = typer.Argument('.', help='path of the MageML project.')


R_PACKAGES_DEFAULT = typer.Option(
    None,
    '--package',
    '-p',
    help='an R package to install; repeat for more. Defaults to the tidyverse.',
)


R_VERSION_DEFAULT = typer.Option('4.6', help='the R version of the environment.')


R_INSTALL_DEFAULT = typer.Option(
    False,
    '--install-r',
    help='install the R version with rig (https://github.com/r-lib/rig) when it is missing.',
)


ENVIRONMENT_DEFAULT = typer.Option(
    None,
    '--environment',
    '-e',
    help='a named environment (r_environments/<name> or rust_environments/<name>); the '
         "project's default environment when left out.",
)


def _r_config(project_path: str, environment: Optional[str] = None):
    from mage_ai.data_preparation.models.block.r import runtime

    try:
        config = runtime.r_config(os.path.realpath(project_path), environment)
    except runtime.REnvironmentError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    if not config.uses_rv:
        print(
            f'[red]{_e(os.path.realpath(project_path))} has no R environment. Create it with '
            f'`mage r init {_e(project_path)}`.[/red]'
        )
        raise typer.Exit(code=1)
    return config


@r_app.command('setup')
def r_setup(
    project_path: str = R_PROJECT_PATH_DEFAULT,
    r_version: str = R_VERSION_DEFAULT,
):
    """
    Check the tools R blocks need, R, rv and rig, and print how to install the missing ones.
    """
    from mage_ai.data_preparation.models.block.r import runtime

    steps = runtime.setup_steps(r_version)
    missing = False
    for step in steps:
        if step['found']:
            print(f'[green]✓[/green] {_e(step["name"])}: {_e(step["found"])}')
            continue
        optional = step.get('optional', False)
        missing = missing or not optional
        print(f'[yellow]✗[/yellow] {_e(step["name"])}: install it with')
        for command in step['commands']:
            print(f'    {_e(command)}')
    if missing:
        print('Then run `mage r setup` again.')
        raise typer.Exit(code=1)
    print(
        f'R blocks can be set up. Create the R environment with `mage r init {_e(project_path)}`; '
        'edit <project>/r/rproject.toml or run `rv add` there to change its packages.'
    )


@r_app.command('init')
def r_init(
    project_path: str = R_PROJECT_PATH_DEFAULT,
    packages: List[str] = R_PACKAGES_DEFAULT,
    r_version: str = R_VERSION_DEFAULT,
    install_r: bool = R_INSTALL_DEFAULT,
    environment: Optional[str] = ENVIRONMENT_DEFAULT,
):
    """
    Create an R environment with rv and install its packages: the project's default in
    <project>/r, or a named one in <project>/r_environments/<name> with --environment.
    """
    from pathlib import Path

    from mage_ai.data_preparation import block_environments
    from mage_ai.data_preparation.models.block.r import runtime

    try:
        name = block_environments.normalized(environment)
    except block_environments.EnvironmentNameError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    if name == block_environments.DEFAULT:
        directory = Path(os.path.realpath(project_path)) / runtime.R_PROJECT_DIRECTORY
    else:
        directory = block_environments.folder(os.path.realpath(project_path), 'r', name)
    try:
        if install_r and not runtime.has_r_version(r_version):
            print(f'Installing R {_e(r_version)} with rig.')
            runtime.install_r(r_version)
        runtime.init_project(directory, packages=packages or None, r_version=r_version)
    except runtime.REnvironmentError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    print(f'Created the R environment in {_e(directory)}. Add packages with `rv add` there.')


R_ADD_PACKAGES = typer.Argument(
    ..., help='R packages: CRAN names such as xgboost, or GitHub repositories such as '
    'tidyverse/dplyr@v1.1.4.')


CRATES_HELP = ('regex, regex@1.11 or polars@0.55\\[lazy,sql]; without a version, the newest '
               'on crates.io.')


RUST_INIT_CRATES = typer.Option(
    None, '--crate', '-c',
    help=f'a crate every Rust block can use: {CRATES_HELP} Repeat for more.')


RUST_ADD_CRATES = typer.Argument(..., help=f'crates: {CRATES_HELP}')


@r_app.command('add')
def r_add(
    packages: List[str] = R_ADD_PACKAGES,
    project_path: str = typer.Option('.', '--project', help=PROJECT_OPTION_HELP),
    environment: Optional[str] = ENVIRONMENT_DEFAULT,
    snapshot: Optional[str] = typer.Option(
        None, '--snapshot', metavar='DATE',
        help='CRAN as on this date (Posit Package Manager), such as 2026-10-12: rv pins '
        'versions by snapshot.'),
    sync: bool = typer.Option(True, '--sync/--no-sync', help='install them now (rv sync).'),
):
    """Add R packages to an R environment, once its rproject.toml resolves, and install them."""
    _add_packages(project_path, 'r', environment, packages, snapshot=snapshot, sync=sync)


def _add_packages(project_path: str, language: str, environment: Optional[str],
                  packages: List[str], snapshot: Optional[str] = None,
                  toolchain: Optional[str] = None, sync: bool = False) -> None:
    from mage_ai.data_preparation import block_environments
    from mage_ai.data_preparation import language_environments as le

    repo_path = os.path.realpath(project_path)
    try:
        name = block_environments.normalized(environment)
        pk = le.environment_id(language, name)
        before = {p['name'] for p in le.detail(repo_path, pk).get('packages') or []}
        row = le.add_packages(repo_path, pk, packages, snapshot=snapshot, toolchain=toolchain)
        if sync and language == 'r':
            print('Installing them (rv sync).')
            row = le.sync_r(repo_path, name)
    except (block_environments.EnvironmentNameError, le.LanguageEnvironmentError) as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    added = sorted({p['name'] for p in row.get('packages') or []} - before)
    print(f'{_e(row["label"])}: ' + (f'added {_e(", ".join(added))}.' if added
                                     else 'every package was listed already.'))


@r_app.command('sync')
def r_sync(
    project_path: str = R_PROJECT_PATH_DEFAULT,
    environment: Optional[str] = ENVIRONMENT_DEFAULT,
):
    """
    Install the packages of an R environment, as rv.lock pins them.
    """
    from mage_ai.data_preparation.models.block.r import runtime

    config = _r_config(project_path, environment)
    try:
        runtime.sync(config)
    except runtime.REnvironmentError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    print(f'The R library of {_e(config.project_dir)} is synced.')


@r_app.command('status')
def r_status(
    project_path: str = R_PROJECT_PATH_DEFAULT,
    environment: Optional[str] = ENVIRONMENT_DEFAULT,
):
    """
    Check that R blocks can run: the R version, the library and the packages MageML needs.
    """
    from mage_ai.data_preparation.models.block.r import runtime

    config = _r_config(project_path, environment)
    report = runtime.status(config)
    for key, value in report['details'].items():
        print(f'{_e(key)}: {_e(value)}')
    for problem in report['problems']:
        print(f'[red]{_e(problem)}[/red]')
    if report['problems']:
        raise typer.Exit(code=1)
    print('R blocks can run.')


rust_app = typer.Typer(
    cls=OrderCommands,
    help='Manage the Cargo workspace that Rust blocks build in.',
    pretty_exceptions_show_locals=False,
)


app.add_typer(rust_app, name='rust')


RUST_PROJECT_PATH_DEFAULT = typer.Argument('.', help='path of the MageML project.')


@rust_app.command('init')
def rust_init(
    project_path: str = RUST_PROJECT_PATH_DEFAULT,
    environment: Optional[str] = ENVIRONMENT_DEFAULT,
    crates: List[str] = RUST_INIT_CRATES,
    toolchain: Optional[str] = typer.Option(
        None, '--toolchain', help='the Rust version blocks build with, such as 1.98.0.'),
):
    """
    Create a Rust environment, the crates Rust blocks use: the project's default in
    <project>/rust, or a named one in <project>/rust_environments/<name> with --environment.
    """
    from mage_ai.data_preparation import block_environments
    from mage_ai.data_preparation import environment_packages as ep
    from mage_ai.data_preparation.models.block.rust import workspace

    try:
        created = workspace.init(os.path.realpath(project_path), environment)
        if crates:
            text, _ = ep.add_crates(created.cargo_toml.read_text(encoding='utf-8'), crates)
            created.cargo_toml.write_text(text, encoding='utf-8')
        if toolchain:
            created.toolchain_toml.write_text(
                ep.with_toolchain(created.toolchain_toml.read_text(encoding='utf-8'), toolchain),
                encoding='utf-8')
    except (block_environments.EnvironmentNameError, ep.PackageError) as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    print(
        f'The Rust environment is in {_e(created.root)}. Add crates under '
        f'\\[workspace.dependencies] in {_e(created.cargo_toml)}.'
    )


@rust_app.command('add')
def rust_add(
    crates: List[str] = RUST_ADD_CRATES,
    project_path: str = typer.Option('.', '--project', help=PROJECT_OPTION_HELP),
    environment: Optional[str] = ENVIRONMENT_DEFAULT,
    toolchain: Optional[str] = typer.Option(
        None, '--toolchain', help='also set the Rust version blocks build with.'),
):
    """Add crates to a Rust environment, once its Cargo.toml resolves (cargo metadata)."""
    _add_packages(project_path, 'rust', environment, crates, toolchain=toolchain)


@rust_app.command('build')
def rust_build(project_path: str = RUST_PROJECT_PATH_DEFAULT):
    """
    Build every Rust block of the project, so runs start without compiling. Use it when
    deploying, or to compile the dependencies once.
    """
    from mage_ai.data_preparation.models.block.rust import project

    reports = project.build_all(os.path.realpath(project_path))
    if not reports:
        print('The project has no Rust blocks.')
        return
    for report in reports:
        if report.ok:
            how = 'cached' if report.cached else f'built in {report.seconds:.1f} s'
            print(f'[green]✓[/green] {_e(report.block.label)}: {_e(how)}')
        else:
            print(f'[red]✗[/red] {_e(report.block.label)}\n{_e(report.error)}')
    failed = sum(not report.ok for report in reports)
    if failed:
        print(f'[red]{_e(failed)} of {len(reports)} Rust blocks do not build.[/red]')
        raise typer.Exit(code=1)
    print(f'All {len(reports)} Rust blocks are built.')


@rust_app.command('status')
def rust_status(
    project_path: str = RUST_PROJECT_PATH_DEFAULT,
    environment: Optional[str] = ENVIRONMENT_DEFAULT,
):
    """
    Check that Rust blocks can build: cargo, rustc, the workspace and its crates.
    """
    from mage_ai.data_preparation import block_environments
    from mage_ai.data_preparation.models.block.rust import project

    try:
        report = project.status(os.path.realpath(project_path), environment)
    except block_environments.EnvironmentNameError as error:
        print(f'[red]{_e(error)}[/red]')
        raise typer.Exit(code=1)
    for key, value in report['details'].items():
        print(f'{_e(key)}: {_e(value)}')
    for problem in report['problems']:
        print(f'[red]{_e(problem)}[/red]')
    if report['problems']:
        raise typer.Exit(code=1)
    print('Rust blocks can build.')
