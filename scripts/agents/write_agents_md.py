"""
Writes the table of skills in the repository's AGENTS.md from the skills' front matter
(.agents/skills/<name>/SKILL.md): each skill's name and the first sentence of its description,
as `mage agents install` lists them in a project's AGENTS.md.

    uv run python scripts/agents/write_agents_md.py
"""
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
SKILLS = ROOT / '.agents' / 'skills'
AGENTS_MD = ROOT / 'AGENTS.md'
START = '<!-- skills:start (written by scripts/agents/write_agents_md.py) -->'
END = '<!-- skills:end -->'


def first_sentence(text: str) -> str:
    """As the Rust front end cuts it (agents.rs first_sentence)."""
    end = text.find('. ')
    return text if end == -1 else text[:end + 1]


DEV_PREFIX = 'mageml-dev-'


def rows(dev: bool) -> list:
    found = []
    for folder in sorted(p for p in SKILLS.iterdir() if (p / 'SKILL.md').is_file()):
        if folder.name.startswith(DEV_PREFIX) != dev:
            continue
        text = (folder / 'SKILL.md').read_text(encoding='utf-8')
        meta = yaml.safe_load(re.match(r'---\n(.*?)\n---\n', text, re.S).group(1))
        found.append(f"| `{meta['name']}` | {first_sentence(meta['description'].strip())} |")
    return found


def table() -> str:
    """The skills for using MageML, then the ones for changing it (mageml-dev-*), which
    `mage agents install` leaves out of users' projects."""
    lines = ['| Skill | What it does |', '| --- | --- |', *rows(dev=False)]
    dev = rows(dev=True)
    if dev:
        lines += ['', 'Skills for changing MageML itself (not installed in projects):', '',
                  '| Skill | What it does |', '| --- | --- |', *dev]
    return '\n'.join(lines)


def text() -> str:
    current = AGENTS_MD.read_text(encoding='utf-8')
    before, rest = current.split(START, 1)
    _, after = rest.split(END, 1)
    return f'{before}{START}\n{table()}\n{END}{after}'


if __name__ == '__main__':
    AGENTS_MD.write_text(text(), encoding='utf-8')
    print(f'wrote the skills of {AGENTS_MD.relative_to(ROOT)}', file=sys.stderr)
