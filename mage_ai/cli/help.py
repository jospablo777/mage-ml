"""`mage help [command]`: the CLI's reference in the terminal, from mage_ai/cli/reference.py,
the same text as the docs' CLI pages, with the examples and their output."""
from typing import List, Optional

import typer

from mage_ai.cli.app import app

COMMAND = typer.Argument(
    None, help='The command, such as run or workers list; none lists every command.')


@app.command(name='help')
def help_command(command: Optional[List[str]] = COMMAND):
    """
    Show a command's reference: what it does, its usage, arguments and options, and examples
    with their output. Without a command, every command by group with its purpose.
    """
    from mage_ai.cli import reference

    found = reference.commands()
    if not command:
        for slug, title, _, _ in reference.PAGES:
            members = [c for c in found.values() if reference.page_of(c.path) == slug
                       and not c.hidden]
            if not members:
                continue
            print(f'\n{title}')
            for item in members:
                print(f'  {item.path:<28} {item.purpose[:90]}')
        print('\nmage help <command> shows one, as `mage <command> --help` does, with '
              'examples.')
        return
    path = ' '.join(command)
    if path not in found:
        close = [p for p in found if p.startswith(command[0])] or \
            [p for p in found if command[0] in p]
        hint = f' Did you mean: {", ".join(close[:5])}?' if close else ''
        print(f'No command mage {path}.{hint} mage help lists them all.')
        raise typer.Exit(code=2)
    print(reference.text(path, found), end='')
