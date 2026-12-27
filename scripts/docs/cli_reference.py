"""
Writes the CLI reference pages, docs/cli/<page>.mdx and docs/cli/index.mdx, from the
commands themselves and mage_ai/cli/examples.yaml (mage_ai/cli/reference.py). The test
mage_ai/tests/cli/test_cli_reference.py fails when a page differs from what this writes,
or a command has no page.

    uv run python scripts/docs/cli_reference.py
"""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / 'docs' / 'cli'
sys.path.insert(0, str(ROOT))

HEADER = '{/* Written by scripts/docs/cli_reference.py from the commands: do not edit. */}'


def prose(text: str) -> str:
    """Text as MDX reads it as text: placeholders such as <project> and braces escaped."""
    text = text.replace('{', '\\{').replace('}', '\\}')
    # A placeholder with the path around it as one piece of code: `<project>/r_environments`.
    return re.sub(r'[\w./:-]*(?:<[^>\n]*>[\w./:-]*)+', lambda m: f'`{m.group(0).rstrip(".")}`'
                  + ('.' if m.group(0).endswith('.') else ''), text)


def cell(text: str) -> str:
    return prose(text).replace('|', '\\|') or ' '


def command_section(command, examples) -> str:
    from mage_ai.cli.reference import paragraphs

    lines = [f'## mage {command.path}', '']
    if command.hidden:
        lines += ['<Note>Used by MageML itself; not meant to be run by hand.</Note>', '']
    for paragraph in paragraphs(command.help):
        if paragraph:
            lines += [prose(paragraph), '']
    lines += ['```text', f'{command.usage}', '```', '']
    if command.params:
        lines += ['| Argument or option | What it is |', '| --- | --- |']
        for param in command.params:
            notes = []
            if param.required:
                notes.append('required')
            if param.default is not None:
                notes.append(f'default `{param.default}`')
            suffix = f' ({", ".join(notes)})' if notes else ''
            name = param.name.upper() if param.kind == 'argument' else param.name
            lines.append(f'| `{name}` | {cell(param.help)}{cell(suffix) if suffix else ""} |')
        lines.append('')
    for example in examples.get(command.path, []):
        lines += [f'**{prose(example["title"])}**', '', '```bash', f'$ {example["run"]}']
        output = (example.get('output') or '').rstrip()
        if output:
            lines += output.splitlines()
        lines += ['```', '']
    return '\n'.join(lines)


# Diagrams of the pages, in scripts/docs/cli_diagrams/*.mmd (Mermaid, which the docs site
# and GitHub draw; check one with mmdc -i <file> -o out.svg). A page's diagrams follow its
# introduction; the index's follow "How mage runs".
DIAGRAM_FOLDER = Path(__file__).with_name('cli_diagrams')
DIAGRAMS = {
    'index': [('How a command runs', 'how-a-command-runs')],
    'projects-and-runs': [
        ('Triggers, runs and their logs', 'triggers-and-runs'),
        ('The states of mage health', 'health-states'),
    ],
    'maintenance': [
        ('When something is off', 'troubleshooting'),
        ('Where mage config finds each setting', 'config-sources'),
    ],
}


def diagrams(slug: str) -> list:
    lines = []
    for title, stem in DIAGRAMS.get(slug, []):
        mermaid = (DIAGRAM_FOLDER / f'{stem}.mmd').read_text(encoding='utf-8').rstrip()
        lines += [f'### {title}', '', '```mermaid', mermaid, '```', '']
    return lines


def pages() -> dict:
    from mage_ai.cli import reference

    found = reference.commands()
    examples = reference.examples()
    written = {}
    index = [
        '---',
        'title: "CLI reference"',
        'sidebarTitle: "Overview"',
        'description: "Every mage command: what it does, its options and examples."',
        'icon: "terminal"',
        '---',
        '',
        HEADER,
        '',
        'Every command of the `mage` CLI, by what it is for. `mage help <command>` and',
        '`mage <command> --help` show the same reference in the terminal, with the examples.',
        'In a uv project, run them as `uv run mage ...`. `mage help <group>`, such as',
        '`mage help triggers`, lists the commands of a group.',
        '',
        'Every command that works on a project takes it in three ways: as its first argument',
        '(`mage run shop sales`), with `--project` (`mage run --project shop sales`), or not at',
        "all inside the project's folder (`mage run sales`).",
        '',
        'When a command fails, the error says what went wrong and what to run next, then',
        'links the command\'s help and its section of this reference:',
        '',
        '```text',
        '$ mage triggers shw my_project',
        '✖ mage triggers: No command shw. Did you mean: show?',
        '  → help: mage help triggers',
        '  → docs: https://github.com/jospablo777/mage-ml/blob/main/docs-md/cli/projects-and-runs.md#mage-triggers-create',
        '```',
        '',
        'Errors are red, warnings yellow and hints dim on a terminal; `NO_COLOR=1` or a pipe',
        'turns colors off.',
        '',
        '## How `mage` runs',
        '',
        '`mage` is a Rust program (the `mageml-cli` package, installed with MageML). It answers',
        'help, and the commands that read state, itself, in milliseconds; every other command',
        'goes to the Python CLI with its arguments, output and exit code unchanged.',
        '',
        '| Variable | What it does |',
        '| --- | --- |',
        '| `MAGE_CLI=python` | Run every command in the Python CLI, without the Rust front end |',
        '| `MAGE_CLI_PYTHON` | The Python interpreter the front end hands commands to; `mage` sets'
        ' it to the one MageML is installed in |',
        '',
        '`mage --version` (or `-V`) prints the version of MageML, and `mage-cli '
        '--cli-version` the front end\'s.',
        '',
        *diagrams('index'),
    ]
    for slug, title, intro, _ in reference.PAGES:
        members = [c for c in found.values() if reference.page_of(c.path) == slug]
        if not members:
            continue
        body = [
            '---',
            f'title: "{title}"',
            f'description: "{intro}"',
            '---',
            '',
            HEADER,
            '',
            prose(intro),
            '',
            *diagrams(slug),
            '| Command | What it does |',
            '| --- | --- |',
        ]
        for command in members:
            anchor = re.sub(r'[^a-z0-9]+', '-', f'mage {command.path}'.lower()).strip('-')
            body.append(f'| [`mage {command.path}`](#{anchor}) | {cell(command.purpose)} |')
        body.append('')
        body += [command_section(command, examples) for command in members]
        written[f'{slug}.mdx'] = '\n'.join(body).rstrip() + '\n'
        index += [f'## [{title}](/cli/{slug})', '', prose(intro), '']
        index += [f'- `mage {c.path}`: {prose(c.purpose)}' for c in members if not c.hidden]
        index.append('')
    written['index.mdx'] = '\n'.join(index).rstrip() + '\n'
    return written


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    expected = pages()
    for name, content in expected.items():
        (OUT / name).write_text(content, encoding='utf-8')
    for stale in OUT.glob('*.mdx'):
        if stale.name not in expected:
            stale.unlink()
    print(f'Wrote {len(expected)} pages to {OUT.relative_to(ROOT)}/')
    return 0


if __name__ == '__main__':
    sys.exit(main())
