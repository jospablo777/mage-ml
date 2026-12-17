"""
The CLI's reference, from the commands themselves: every command's purpose, usage, arguments
and options, and the curated examples of examples.yaml (with their real output). The docs
pages (scripts/docs/cli_reference.py) and `mage help <command>` both come from here, so the
reference cannot drift from the code (CLI1 in the plan).
"""
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

import yaml

EXAMPLES = Path(__file__).with_name('examples.yaml')

# The docs pages, in order, and the commands each holds (a group name holds its commands).
PAGES = [
    ('projects-and-runs', 'Projects and runs', 'Create a project, start the server, run '
     'pipelines and look into their runs.', [
         'init', 'agents', 'start', 'run', 'tui', 'pipelines', 'triggers', 'runs', 'logs',
         'outputs', 'health', 'secrets', 'variables', 'backfills',
         'run-timeline',
         'run-diff',
         'reproduce',
         'reproduce-run',
         'partitions', 'preview', 'verify-fusion', 'golden', 'approvals', 'approve', 'openapi',
     ]),
    ('environments', 'Environments', 'The Python workers, R and Rust environments blocks run '
     'in, and the disk they use.', ['workers', 'r', 'rust', 'storage']),
    ('services-and-sharing', 'Services, exports and sharing', 'Run pipelines without MageML, '
     'move them between projects, and share apps, reports and tables.', [
         'service', 'export', 'spark-stream', 'project-export', 'project-import', 'promote',
         'promotions', 'apps', 'reports', 'shares',
     ]),
    ('data-and-quality', 'Data and quality', 'Development data, example datasets, data '
     'contracts and monitors.', [
         'data', 'examples', 'contract-draft', 'contract-check', 'contract-compat',
         'monitor-status', 'monitor-silence',
     ]),
    ('models', 'Models and features', 'Model releases and the Feast feature store.', [
        'release-status', 'release-promote', 'release-rollback', 'feature-store',
    ]),
    ('maintenance', 'Maintenance', 'Check the setup, see what runs, clean stored outputs and '
     'logs, and cloud clusters.', [
         'doctor', 'status', 'config', 'db', 'completions', 'upgrade-check',
         'clean-cached-variables',
         'clean-old-logs',
         'create-spark-cluster', 'help',
     ]),
]


@dataclass
class Param:
    name: str
    kind: str  # argument or option
    help: str
    default: Optional[str]
    required: bool


@dataclass
class Command:
    path: str
    help: str
    usage: str
    params: List[Param] = field(default_factory=list)
    hidden: bool = False

    @property
    def purpose(self) -> str:
        return paragraphs(self.help)[0] if self.help.strip() else ''


def paragraphs(text: str) -> List[str]:
    text = (text or '').replace('\b', '')
    blocks = [re.sub(r'\s*\n\s*', ' ', b).strip() for b in re.split(r'\n\s*\n', text)]
    return [b for b in blocks if b] or ['']


def root_command():
    from typer.main import get_command

    from mage_ai.cli.main import app

    return get_command(app)


def argument_name(param) -> str:
    """
    An argument's name in the reference. typer 0.29 carries its own copy of click, whose
    arguments have no human_readable_name: `mage help` failed on a fresh install, which
    resolves the newest typer (I-1044).
    """
    return (getattr(param, 'human_readable_name', None)
            or getattr(param, 'display_name_raw', None)
            or param.name)


def commands(root=None) -> Dict[str, Command]:
    """Every command, by its path (`workers list`), groups left out."""
    root = root or root_command()
    # Typer carries its own click: its classes, not the installed click's.
    context_class = type(click_context(root))
    found: Dict[str, Command] = {}

    def walk(group, prefix: List[str], parent):
        for name, command in sorted(group.commands.items()):
            path = prefix + [name]
            context = context_class(command, info_name=name, parent=parent)
            if hasattr(command, 'commands'):
                walk(command, path, context)
                continue
            params = []
            for param in command.params:
                if param.name in ('help',) or getattr(param, 'hidden', False):
                    continue
                if param.param_type_name == 'option':
                    names = ', '.join(param.opts + param.secondary_opts)
                    default = None
                    if param.default not in (None, False, (), '') and not callable(param.default):
                        default = str(param.default)
                    params.append(Param(names, 'option', param.help or '', default,
                                        bool(param.required)))
                else:
                    params.append(Param(argument_name(param), 'argument',
                                        getattr(param, 'help', '') or '', None,
                                        bool(param.required)))
            pieces = re.sub(r'\{(\w+)\}', lambda m: m.group(1).upper(),
                            ' '.join(command.collect_usage_pieces(context)))
            pieces = re.sub(r'\[([a-z_]+)\]', lambda m: f'[{m.group(1).upper()}]', pieces)
            found[' '.join(path)] = Command(
                path=' '.join(path),
                help=command.help or '',
                usage=f'mage {" ".join(path)} {pieces}'.strip(),
                params=params,
                hidden=bool(getattr(command, 'hidden', False)),
            )

    walk(root, [], click_context(root))
    return found


def click_context(root):
    return root.make_context('mage', [], resilient_parsing=True)


def page_of(path: str) -> Optional[str]:
    first = path.split(' ')[0]
    for slug, _, _, members in PAGES:
        if path in members or first in members:
            return slug
    return None


def examples() -> Dict[str, List[Dict]]:
    with open(EXAMPLES, encoding='utf-8') as file:
        return yaml.safe_load(file) or {}


def text(path: str, found: Optional[Dict[str, Command]] = None) -> str:
    """A command's reference as plain text, for `mage help <command>`."""
    found = found or commands()
    command = found[path]
    lines = [f'mage {path}', '', *[p for p in paragraphs(command.help)], '',
             f'Usage: {command.usage}']
    arguments = [p for p in command.params if p.kind == 'argument']
    options = [p for p in command.params if p.kind == 'option']
    for title, params in (('Arguments', arguments), ('Options', options)):
        if params:
            lines += ['', f'{title}:']
            for param in params:
                extra = []
                if param.required:
                    extra.append('required')
                if param.default is not None:
                    extra.append(f'default {param.default}')
                suffix = f' ({", ".join(extra)})' if extra else ''
                lines.append(f'  {param.name}  {param.help}{suffix}'.rstrip())
    for example in examples().get(path, []):
        lines += ['', f'Example: {example["title"]}', f'  $ {example["run"]}']
        for line in (example.get('output') or '').rstrip().splitlines():
            lines.append(f'  {line}')
    return '\n'.join(lines).rstrip() + '\n'


def export(found: Optional[Dict[str, Command]] = None) -> Dict:
    """The reference as data, for the Rust front end (rust/mageml_cli/commands.json): it
    prints help and completes commands from this without starting Python. The help text it
    prints is text() and the listing of `mage help`, byte for byte (a test compares them)."""
    found = found or commands()
    all_examples = examples()
    return dict(
        version=1,
        pages=[dict(slug=slug, title=title, description=description)
               for slug, title, description, _ in PAGES],
        commands=[
            dict(
                path=command.path,
                page=page_of(command.path),
                hidden=command.hidden,
                purpose=command.purpose,
                paragraphs=paragraphs(command.help),
                usage=command.usage,
                params=[dict(name=p.name, kind=p.kind, help=p.help, default=p.default,
                             required=p.required) for p in command.params],
                examples=[dict(title=e['title'], run=e['run'],
                               output=e.get('output') or '')
                          for e in all_examples.get(command.path, [])],
            )
            # In the order of commands(): `mage help` lists and suggests in this order.
            for command in found.values()
        ],
    )


def short(text: str, width: int = 90) -> str:
    """A purpose in at most `width` characters, cut at a word with an ellipsis."""
    if len(text) <= width:
        return text
    cut = text[:width - 1]
    if ' ' in cut:
        cut = cut[:cut.rindex(' ')]
    return cut.rstrip(' ,;:(') + '…'


def group_listing(group: str, found: Optional[Dict[str, Command]] = None) -> str:
    """`mage help <group>` and `mage <group> --help`: the commands of a group."""
    found = found or commands()
    lines = [f'mage {group}', '', 'Commands:']
    for item in found.values():
        if item.path.startswith(f'{group} ') and not item.hidden:
            lines.append(f'  {item.path:<28} {short(item.purpose)}')
    lines += ['', 'mage help <command> shows one, with examples.']
    return '\n'.join(lines) + '\n'


def is_group(path: str, found: Optional[Dict[str, Command]] = None) -> bool:
    """Whether `path` starts commands (`workers`, `r`) without being one."""
    found = found or commands()
    return bool(path) and any(p.startswith(f'{path} ') for p in found)


def listing(found: Optional[Dict[str, Command]] = None) -> str:
    """`mage help` without a command: every command by group with its purpose."""
    found = found or commands()
    lines = []
    for slug, title, _, _ in PAGES:
        members = [c for c in found.values() if page_of(c.path) == slug and not c.hidden]
        if not members:
            continue
        lines += ['', title]
        for item in members:
            lines.append(f'  {item.path:<28} {short(item.purpose)}')
    lines += ['', 'mage help <command> shows one, as `mage <command> --help` does, with '
              'examples.']
    return '\n'.join(lines) + '\n'
