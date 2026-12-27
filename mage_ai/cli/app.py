"""The `mage` command: the typer app every command module registers on."""
import rich
import typer
from click import Context
from rich.markup import escape
from typer.core import TyperGroup

from mage_ai.cli.project_argument import place_project
from mage_ai.data_preparation.repo_manager import ProjectType


def configure_output() -> None:
    """
    rich.print cut long lines (paths, commands to copy) at 80 columns when the output was not
    a terminal: a pipe or a log got "...installation manager (optional, recommended): " and
    the path on the next line (I-1033). A terminal wraps them itself.
    """
    rich.reconfigure(soft_wrap=True)


configure_output()


def _e(value) -> str:
    """A value printed with rich, which would drop text in brackets such as [dependencies]."""
    return escape(str(value))


def require_project(project_path: str) -> str:
    """The project's real path, or exit 2 when the folder is no MageML project (no
    metadata.yaml): commands wrote pipelines and a database into any folder they were given."""
    import os

    path = os.path.realpath(project_path)
    if not os.path.isfile(os.path.join(path, 'metadata.yaml')):
        rich.print(f'[red]{_e(path)} is not a MageML project.[/red]')
        raise typer.Exit(code=2)
    return path


PROJECT_HELP = 'path of the MageML project; the current folder when it is left out.'
PROJECT_OPTION_HELP = 'path of the MageML project; also the first argument.'


class ProjectCommands(TyperGroup):
    """A group whose commands take the project in any of the ways project_argument.py says."""

    def resolve_command(self, ctx: Context, args):
        name, command, rest = super().resolve_command(ctx, args)
        # mage init makes a project: the current one is not it when none is named.
        makes_one = name == 'init' and ctx.parent is None
        if command is not None and not isinstance(command, TyperGroup) and not makes_one:
            rest = place_project(command, list(rest))
        return name, command, rest


class OrderCommands(ProjectCommands):
    def list_commands(self, ctx: Context):
        """Return list of commands in the order they appear."""
        return list(self.commands)


app = typer.Typer(
    cls=OrderCommands,
    pretty_exceptions_show_locals=False,
)


def _print_version(value: bool) -> None:
    if value:
        from mage_ai.server.constants import VERSION

        typer.echo(f'mage-ml {VERSION}')
        raise typer.Exit()


@app.callback()
def _options(
    version: bool = typer.Option(
        False, '--version', '-V', is_eager=True, callback=_print_version,
        help='Print the MageML version and exit.',
    ),
) -> None:
    # `mage --version` was "No such option: --version".
    pass


INIT_PROJECT_PATH_DEFAULT = typer.Argument(..., help='path of the MageML project to be created.')


INIT_PROJECT_TYPE_DEFAULT = typer.Option(
    ProjectType.STANDALONE.value,
    help='type of project to create, options are main, sub, or standalone',
)


RUN_RUNTIME_VARS_DEFAULT = typer.Option(
    None, help='specify runtime variables. These will overwrite the pipeline global variables.'
)
