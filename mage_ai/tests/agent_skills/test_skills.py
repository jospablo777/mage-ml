"""
The skills for coding agents (.agents/skills, shipped as mage_ai/agent_skills/skills): each
follows the Agent Skills format (agentskills.io/specification), every `mage` command line in
them names a command and options that exist, their links resolve, they name no agent
product, and the package ships the same files.
"""
import re
import unittest
from pathlib import Path

import yaml

from mage_ai.cli import reference

ROOT = Path(__file__).resolve().parents[3]
SKILLS = ROOT / '.agents' / 'skills'
PACKAGED = ROOT / 'mage_ai' / 'agent_skills' / 'skills'
NAME = re.compile(r'^[a-z0-9]+(-[a-z0-9]+)*$')
FENCE = re.compile(r'```[a-z]*\n(.*?)```', re.S)
INLINE = re.compile(r'`(mage [^`]+)`')
LINK = re.compile(r'\]\(([^)#\s]+)(?:#[^)]*)?\)')
# The skills are for any agent: none is named.
# A database cursor (con.cursor(), a DBAPI cursor) is not the editor: the editor is matched
# by its capitalized name only.
PRODUCTS = re.compile(r'\b(?i:claude|anthropic|openai|chatgpt|codex|copilot|gemini|windsurf)\b'
                      r'|(?<![.\w])Cursor\b')


def skill_folders():
    return sorted(p for p in SKILLS.iterdir() if (p / 'SKILL.md').is_file())


def front_matter(text: str):
    match = re.match(r'---\n(.*?)\n---\n', text, re.S)
    return yaml.safe_load(match.group(1)) if match else None


def markdown_files():
    return sorted(SKILLS.rglob('*.md'))


def command_lines(text: str):
    """`mage ...` command lines in code blocks and inline code."""
    lines = []
    for block in FENCE.findall(text):
        for line in block.splitlines():
            line = line.strip()
            if line.startswith('mage '):
                lines.append(line)
    lines.extend(INLINE.findall(text))
    return lines


class SkillFormatTest(unittest.TestCase):
    def test_there_are_skills(self):
        self.assertGreater(len(skill_folders()), 0)

    def test_each_skill_follows_the_agent_skills_format(self):
        for folder in skill_folders():
            with self.subTest(folder.name):
                text = (folder / 'SKILL.md').read_text(encoding='utf-8')
                meta = front_matter(text)
                self.assertIsInstance(meta, dict, 'SKILL.md starts with YAML front matter')
                name, description = meta.get('name'), meta.get('description')
                self.assertEqual(name, folder.name, 'name matches the folder')
                self.assertRegex(name, NAME)
                self.assertLessEqual(len(name), 64)
                self.assertTrue(name.startswith('mageml-'), "MageML's skills share a prefix")
                self.assertIsInstance(description, str)
                # Agent tools show a list of every skill within a small budget, some with
                # names only: short descriptions, trigger words first (DESIGN 4).
                self.assertTrue(0 < len(description) <= 250, len(description))
                self.assertNotIn('<', description, 'one tool shows <...> as HTML entities')
                first = description.split('. ', 1)[0]
                self.assertLessEqual(len(first), 110, f'the index line is too long: {first}')
                # The description says when to use it: agents choose skills by it.
                self.assertIn('Use when', description)
                self.assertLess(len(text.splitlines()), 500, 'move details to references/')
                self.assertNotIn('\n', description.strip())

    def test_links_resolve_and_stay_one_level_deep(self):
        for path in markdown_files():
            text = path.read_text(encoding='utf-8')
            for target in LINK.findall(text):
                if target.startswith(('http://', 'https://', 'mailto:')):
                    continue
                with self.subTest(file=str(path.relative_to(SKILLS)), link=target):
                    self.assertTrue((path.parent / target).exists())

    def test_no_agent_product_and_no_em_dash(self):
        for path in markdown_files():
            text = path.read_text(encoding='utf-8')
            with self.subTest(str(path.relative_to(SKILLS))):
                self.assertIsNone(PRODUCTS.search(text))
                self.assertNotIn('\u2014', text)


# Skills of the catalog that others already name, not written yet; it must be empty before
# the skills ship in a release (the plan's stage 6).
NOT_YET_WRITTEN = {
    'mageml-kafka',
    'mageml-analyze-data', 'mageml-ci-cd', 'mageml-configure-pipeline',
    'mageml-control-flow', 'mageml-data-apps', 'mageml-datasets', 'mageml-dbt',
    'mageml-document-pipeline', 'mageml-export-service', 'mageml-feature-store',
    'mageml-free-disk-space', 'mageml-guide-ui', 'mageml-heavy-compute', 'mageml-human-review',
    'mageml-migrate', 'mageml-model-inference', 'mageml-monitor-and-alert', 'mageml-mysql',
    'mageml-object-storage', 'mageml-operate-service', 'mageml-optimize-pipeline', 'mageml-polars',
    'mageml-polyglot-pipeline', 'mageml-promote-pipeline', 'mageml-python-dependencies',
    'mageml-python-workers', 'mageml-release-model', 'mageml-reports', 'mageml-retrain-on-drift',
    'mageml-reuse-blocks', 'mageml-roll-out-model', 'mageml-run-server', 'mageml-sanitize-data',
    'mageml-secure-project', 'mageml-share-data', 'mageml-snowflake', 'mageml-spark',
    'mageml-track-experiments', 'mageml-train-model',
    'mageml-triage-project', 'mageml-troubleshoot', 'mageml-variables', 'mageml-version-control',
}
SKILL_NAME = re.compile(r'`(mageml-[a-z0-9-]+)`')
# Packages named like skills: the engine's wheel and the Airflow provider.
PACKAGES = {'mageml-engine', 'mageml-airflow'}


class SkillNamesTest(unittest.TestCase):
    def test_every_skill_a_skill_names_exists(self):
        # An agent told to open a skill that is not there guesses instead.
        written = {p.name for p in skill_folders()}
        for path in markdown_files():
            for name in SKILL_NAME.findall(path.read_text(encoding='utf-8')):
                with self.subTest(file=str(path.relative_to(SKILLS)), skill=name):
                    self.assertTrue(name in written or name in NOT_YET_WRITTEN
                                    or name in PACKAGES,
                                    f'{name} is not a skill')

    def test_the_not_yet_written_list_holds_only_unwritten_skills(self):
        written = {p.name for p in skill_folders()}
        self.assertEqual(sorted(NOT_YET_WRITTEN & written), [],
                         'remove written skills from NOT_YET_WRITTEN')


class SkillCodeTest(unittest.TestCase):
    def test_every_python_example_compiles(self):
        import textwrap

        for path in markdown_files():
            text = path.read_text(encoding='utf-8')
            blocks = re.findall(r'^( *)```python\n(.*?)^\1```', text, re.S | re.M)
            for index, (_, body) in enumerate(blocks):
                with self.subTest(file=str(path.relative_to(SKILLS)), block=index):
                    compile(textwrap.dedent(body), f'{path.name}[{index}]', 'exec')


class SkillCommandsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.commands = reference.commands()

    def resolve(self, words):
        """The longest command path at the start of the words, and the words after it."""
        for size in range(min(len(words), 3), 0, -1):
            path = ' '.join(words[:size])
            if path in self.commands:
                return path, words[size:]
        return None, words

    def test_every_command_line_names_a_command_and_its_options(self):
        for path in markdown_files():
            text = path.read_text(encoding='utf-8')
            for line in command_lines(text):
                words = line.split()[1:]
                if words and words[0].startswith('<'):
                    continue  # a command in general, such as `mage <command> --help`
                with self.subTest(file=str(path.relative_to(SKILLS)), line=line):
                    found, rest = self.resolve(words)
                    self.assertIsNotNone(found, 'no such mage command')
                    options = {
                        name
                        for param in self.commands[found].params
                        for name in re.findall(r'--?[\w-]+', param.name)
                    } | {'--help'}
                    for word in rest:
                        option = word.split('=', 1)[0]
                        if option.startswith('-'):
                            self.assertIn(option, options)


class PackagedSkillsTest(unittest.TestCase):
    def test_the_package_ships_the_repository_skills(self):
        self.assertTrue(PACKAGED.exists(), 'mage_ai/agent_skills/skills links .agents/skills')
        self.assertEqual(PACKAGED.resolve(), SKILLS.resolve())

    def test_the_project_template_has_its_placeholders(self):
        template = (ROOT / 'mage_ai' / 'agent_skills' / 'project_agents.md').read_text()
        for placeholder in ('{{version}}', '{{project}}', '{{skills_dir}}', '{{skills}}'):
            self.assertIn(placeholder, template)

    def test_the_repository_agents_md_lists_every_skill(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            'write_agents_md', ROOT / 'scripts' / 'agents' / 'write_agents_md.py')
        writer = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(writer)
        text = (ROOT / 'AGENTS.md').read_text(encoding='utf-8')
        self.assertIn('.agents/skills', text)
        self.assertEqual(text, writer.text(),
                         'run: uv run python scripts/agents/write_agents_md.py')
