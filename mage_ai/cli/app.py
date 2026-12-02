"""The `mage` command: the typer app every command module registers on."""
import typer
from click import Context
from rich.markup import escape
from typer.core import TyperGroup

from mage_ai.data_preparation.repo_manager import ProjectType


def _e(value) -> str:
    """A value printed with rich, which would drop text in brackets such as [dependencies]."""
    return escape(str(value))


class OrderCommands(TyperGroup):
    def list_commands(self, ctx: Context):
        """Return list of commands in the order they appear."""
        return list(self.commands)


app = typer.Typer(
    cls=OrderCommands,
    pretty_exceptions_show_locals=False,
)


INIT_PROJECT_PATH_DEFAULT = typer.Argument(..., help='path of the MageML project to be created.')


INIT_PROJECT_TYPE_DEFAULT = typer.Option(
    ProjectType.STANDALONE.value,
    help='type of project to create, options are main, sub, or standalone',
)


RUN_RUNTIME_VARS_DEFAULT = typer.Option(
    None, help='specify runtime variables. These will overwrite the pipeline global variables.'
)
