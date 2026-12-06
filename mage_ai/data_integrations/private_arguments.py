"""
The JSON a Singer program takes, in private files rather than on its command line (I-874).

A process's command line is readable by every user of the host (`ps`, /proc/<pid>/cmdline),
and Linux refuses a single argument of 128 KiB or more (E2BIG). A config's passwords were in
plain sight while a sync ran, and the catalog of a few hundred tables failed the run before
it began. Each JSON argument the program also takes from a file goes into a file only its user
can read, in a folder removed when the program ends.

The programs read a file flag as they read the JSON one: a source merges the settings' config
under a `--config` file as under `--config_json`, and the config built from the settings holds
every key of theirs. A flag whose file form is already on the command line stays as it is, so
the order the program merges them in does not change.
"""
import json
import os
import shutil
import tempfile
from contextlib import contextmanager
from typing import Dict, Iterator, List

SOURCE = {'--config_json': '--config', '--catalog_json': '--catalog', '--state_json': '--state'}
# MageML's Python destinations take their catalog only as JSON; the engine's take a file.
PYTHON_DESTINATION = {'--config_json': '--config'}
ENGINE_DESTINATION = {'--config_json': '--config', '--catalog_json': '--catalog'}


def _files(args: List[str], role: str) -> Dict[str, str]:
    if role == 'source':
        return SOURCE
    # The engine's command: [binary, 'singer', role, uuid, ...].
    if len(args) > 2 and args[1] == 'singer':
        return ENGINE_DESTINATION
    return PYTHON_DESTINATION


def _ascii(text: str) -> str:
    """
    The JSON as ASCII: a Python program opens the file in the locale's encoding, which
    reads any ASCII the same.
    """
    if text.isascii():
        return text
    try:
        return json.dumps(json.loads(text))
    except ValueError:
        return text


@contextmanager
def private_arguments(args: List[str], role: str) -> Iterator[List[str]]:
    """
    The command with its JSON arguments in files, for as long as the block runs: wrap the
    program's whole run in it, as a destination reads its config when it first needs it.
    """
    files = _files(args, role)
    given = set(args)
    moved = {flag: target for flag, target in files.items()
             if flag in given and target not in given}
    if not moved:
        yield list(args)
        return
    # mkdtemp makes the folder for this user only (0700).
    folder = tempfile.mkdtemp(prefix='mage-singer-')
    try:
        command = []
        index = 0
        while index < len(args):
            flag = args[index]
            if flag in moved and index + 1 < len(args):
                target = moved.pop(flag)
                path = os.path.join(folder, f'{target.lstrip("-")}.json')
                descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with open(descriptor, 'w', encoding='utf-8') as file:
                    file.write(_ascii(args[index + 1]))
                command += [target, path]
                index += 2
                continue
            command.append(flag)
            index += 1
        yield command
    finally:
        shutil.rmtree(folder, ignore_errors=True)
