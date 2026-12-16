"""
`mage agents`: guidance for coding agents that work in a MageML project. The skills ship
with MageML (mage_ai/agent_skills, the repository's .agents/skills) in the open Agent Skills
format, and the Rust front end installs and checks them (rust/mageml_cli/src/agents.rs);
these definitions give the commands their reference and help.
"""
from typing import List, Optional

import typer

from mage_ai.cli.app import OrderCommands, app
from mage_ai.cli.system import JSON_OUTPUT, _needs_rust

agents_app = typer.Typer(
    cls=OrderCommands,
    help='Skills and AGENTS.md for coding agents that work in a MageML project.',
    pretty_exceptions_show_locals=False,
)
app.add_typer(agents_app, name='agents')

FOLDER = typer.Argument('.', help='the MageML project (the current folder by default).')
ROOT = typer.Option(None, '--root', help='the folder that gets AGENTS.md and .agents/: the git '
                    "repository's root around the project by default, else the project.")


SKILLS_DIRS = typer.Option(
    None, '--skills-dir',
    help='where the skills go, from the root (.agents/skills by default); repeat it for agent '
         'tools that read another folder, such as .claude/skills or .bob/skills.')
INSTRUCTIONS_FILES = typer.Option(
    None, '--instructions-file',
    help='the file that gets the section about the skills, from the root (AGENTS.md by '
         'default); repeat it for a tool that reads another file, such as CLAUDE.md.')


@agents_app.command('list')
def agents_list(as_json: bool = JSON_OUTPUT):
    """List the skills this MageML ships for coding agents, with what each is for."""
    _needs_rust('agents list')


@agents_app.command('install')
def agents_install(
    project_path: str = FOLDER,
    root: str = ROOT,
    skills_dir: Optional[List[str]] = SKILLS_DIRS,
    instructions_file: Optional[List[str]] = INSTRUCTIONS_FILES,
    force: bool = typer.Option(False, '--force', help='also replace skills you edited.'),
):
    """
    Put this MageML's skills for coding agents in a project: one folder each in
    .agents/skills/ (and every other --skills-dir), in the open Agent Skills format, and a
    section of AGENTS.md (and every other --instructions-file) that says where they are and
    what each is for. Run it again after an upgrade: skills you edited stay unless --force. A
    folder or file left out of a later install loses what MageML wrote there.
    """
    _needs_rust('agents install')


@agents_app.command('check')
def agents_check(project_path: str = FOLDER, root: str = ROOT, as_json: bool = JSON_OUTPUT):
    """
    Check that a project's skills and AGENTS.md section are those of the installed MageML:
    each skill current, outdated, edited, missing or retired, in every folder the install
    wrote, and copies in other skills folders it did not write. Exits with 1 when one is not
    current.
    """
    _needs_rust('agents check')


@agents_app.command('pack')
def agents_pack(
    out: str = typer.Option('mageml-skills', '--out', help='the folder that gets the zips.'),
):
    """
    Zip each skill this MageML ships, one file per skill with its folder inside, for agent
    apps that take skills as uploads instead of reading a project's folder.
    """
    _needs_rust('agents pack')
