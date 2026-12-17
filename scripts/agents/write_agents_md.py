"""
Writes the skills of the repository's AGENTS.md from the skills' front matter
(.agents/skills/<name>/SKILL.md) and their areas (mage_ai/agent_skills/areas.yaml): under each
area, each skill's name and the first sentence of its description, as `mage agents install`
lists them in a project's AGENTS.md.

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
AREAS = ROOT / 'mage_ai' / 'agent_skills' / 'areas.yaml'
HEADER = ['| Skill | What it does |', '| --- | --- |']


def descriptions() -> dict:
    """Each skill's name and the first sentence of its description."""
    found = {}
    for folder in sorted(p for p in SKILLS.iterdir() if (p / 'SKILL.md').is_file()):
        text = (folder / 'SKILL.md').read_text(encoding='utf-8')
        meta = yaml.safe_load(re.match(r'---\n(.*?)\n---\n', text, re.S).group(1))
        found[meta['name']] = first_sentence(meta['description'].strip())
    return found


def areas() -> list:
    """The areas of areas.yaml: (title, skill names), as `mage agents install` groups them."""
    listed = yaml.safe_load(AREAS.read_text(encoding='utf-8')) or []
    return [(area['title'], list(area['skills'])) for area in listed]


def table() -> str:
    """The skills for using MageML under their areas, then the ones for changing it
    (mageml-dev-*), which `mage agents install` leaves out of users' projects."""
    known = descriptions()
    lines, grouped = [], set()
    for title, names in areas():
        rows = [f'| `{name}` | {known[name]} |' for name in names if name in known]
        grouped.update(names)
        if rows:
            lines += [f'### {title}', '', *HEADER, *rows, '']
    rest = [n for n in known if n not in grouped and not n.startswith(DEV_PREFIX)]
    if rest:
        lines += ['### Other', '', *HEADER, *(f'| `{n}` | {known[n]} |' for n in rest), '']
    dev = [f'| `{n}` | {known[n]} |' for n in known if n.startswith(DEV_PREFIX)]
    if dev:
        lines += ['### Changing MageML itself (not installed in projects)', '', *HEADER, *dev]
    return '\n'.join(lines).rstrip('\n')


def text() -> str:
    current = AGENTS_MD.read_text(encoding='utf-8')
    before, rest = current.split(START, 1)
    _, after = rest.split(END, 1)
    return f'{before}{START}\n{table()}\n{END}{after}'


if __name__ == '__main__':
    AGENTS_MD.write_text(text(), encoding='utf-8')
    print(f'wrote the skills of {AGENTS_MD.relative_to(ROOT)}', file=sys.stderr)
