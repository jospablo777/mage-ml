"""The Markdown export of the docs (scripts/docs/export_markdown.py), which GitHub shows."""
import importlib.util
import json
import shutil
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    'export_markdown', ROOT / 'scripts' / 'docs' / 'export_markdown.py',
)
export_markdown = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(export_markdown)


class ExportTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.docs = self.root / 'docs'
        self.out = self.root / 'docs-md'
        (self.docs / 'guides').mkdir(parents=True)
        (self.docs / 'images').mkdir()
        (self.docs / 'images' / 'a.light.svg').write_text('<svg/>')
        (self.docs / 'images' / 'a.dark.svg').write_text('<svg/>')
        (self.docs / 'docs.json').write_text(json.dumps({
            'navigation': {'tabs': [{'tab': 'Guides', 'groups': [
                {'group': 'Start', 'pages': ['guides/page', 'guides/other']},
            ]}]},
            'redirects': [{'source': '/old', 'destination': '/guides/other'}],
        }))
        (self.docs / 'guides' / 'other.mdx').write_text('---\ntitle: "Other"\n---\nText.\n')

    def page(self, body: str) -> str:
        (self.docs / 'guides' / 'page.mdx').write_text(
            '---\ntitle: "Page"\ndescription: "About [it](/guides/other)."\n---\n\n'
            + textwrap.dedent(body)
        )
        problems = export_markdown.export(self.docs, self.out)
        self.assertEqual(problems, [])
        return (self.out / 'guides' / 'page.md').read_text()

    def test_title_description_and_links(self):
        text = self.page('See [other](/guides/other#part) and [old](/old).\n')
        self.assertTrue(text.startswith('# Page\n\n*About [it](other.md).*'))
        self.assertIn('[other](other.md#part)', text)
        self.assertIn('[old](other.md)', text)

    def test_callouts_become_github_alerts(self):
        text = self.page("""
            <Note>
              One line.

              Two lines.
            </Note>
            <Warning>Careful.</Warning>
        """)
        self.assertIn('> [!NOTE]\n> One line.\n>\n> Two lines.', text)
        self.assertIn('> [!WARNING]\n> Careful.', text)

    def test_light_and_dark_images_become_a_picture(self):
        text = self.page("""
            <Frame caption="A diagram">
              <img className="block dark:hidden" src="/images/a.light.svg" alt="A" />
              <img className="hidden dark:block" src="/images/a.dark.svg" alt="A" />
            </Frame>
        """)
        self.assertIn(
            '<picture>\n'
            '  <source media="(prefers-color-scheme: dark)" '
            'srcset="../../docs/images/a.dark.svg">\n'
            '  <img src="../../docs/images/a.light.svg" alt="A" />\n'
            '</picture>',
            text,
        )
        self.assertIn('*A diagram*', text)

    def test_components_are_dedented_and_code_is_kept(self):
        text = self.page("""
            <Tabs>
              <Tab title="macOS">
                Install it:

                ```rust
                fn transform(data: LazyFrame) -> Result<LazyFrame> { Ok(data) }
                ```
              </Tab>
            </Tabs>
            <AccordionGroup>
              <Accordion title="More">
                Hidden text.
              </Accordion>
            </AccordionGroup>
            <Steps>
              <Step title="First">One.</Step>
              <Step title="Second">Two.</Step>
            </Steps>
        """)
        self.assertIn('**macOS**\n\nInstall it:\n\n```rust\nfn transform(data: LazyFrame)', text)
        self.assertIn('<details><summary>More</summary>\n\nHidden text.\n\n</details>', text)
        self.assertIn('**1. First**', text)
        self.assertIn('**2. Second**', text)
        self.assertNotIn('<Tab', text)

    def test_the_index_follows_the_navigation(self):
        self.page('Text.\n')
        index = (self.out / 'README.md').read_text()
        self.assertIn('## Guides', index)
        self.assertIn('- [Page](guides/page.md)\n- [Other](guides/other.md)', index)


class CommittedExportTest(unittest.TestCase):
    def test_docs_md_matches_docs(self):
        """docs-md/ is regenerated with the docs: run scripts/docs/export_markdown.py."""
        out = Path(tempfile.mkdtemp()) / 'docs-md'
        self.addCleanup(shutil.rmtree, out.parent, True)
        problems = export_markdown.export(export_markdown.DOCS, out)
        self.assertEqual(problems, [])
        committed = export_markdown.OUT
        expected = {p.relative_to(out): p.read_text() for p in out.rglob('*.md')}
        actual = {p.relative_to(committed): p.read_text() for p in committed.rglob('*.md')}
        self.assertEqual(sorted(actual), sorted(expected))
        stale = [str(p) for p in expected if actual.get(p) != expected[p]]
        self.assertEqual(stale, [])

    @unittest.skipUnless(
        shutil.which('git') and (ROOT / '.git').exists(), 'needs a git checkout',
    )
    def test_git_tracks_every_exported_page(self):
        """
        .gitignore had scratch* for scratch files, which also ignored the exported
        docs-md/design/blocks/scratchpad.md: it was never committed, and the test above
        failed on every fresh clone.
        """
        out = Path(tempfile.mkdtemp()) / 'docs-md'
        self.addCleanup(shutil.rmtree, out.parent, True)
        export_markdown.export(export_markdown.DOCS, out)
        pages = [str(Path('docs-md', p.relative_to(out))) for p in out.rglob('*.md')]
        ignored = subprocess.run(
            ['git', 'check-ignore', '--no-index', '--stdin'],
            cwd=ROOT, input='\n'.join(pages), capture_output=True, text=True,
        )
        self.assertEqual(ignored.stdout.split(), [])


class TutorialInstallTest(unittest.TestCase):
    def test_the_inference_tutorial_installs_what_its_blocks_import(self):
        """
        The tutorial said to install only skl2onnx, but train_model imports skops,
        which a plain install of MageML does not have.
        """
        import re
        import sys
        import tomllib
        from importlib.metadata import packages_distributions

        text = (ROOT / 'docs' / 'getting-started' / 'inference-service.mdx').read_text()
        project = tomllib.loads((ROOT / 'pyproject.toml').read_text())['project']
        base = {re.split(r'[<>=!~;\[ ]', d)[0].lower() for d in project['dependencies']}
        installed = {
            name.lower()
            for line in re.findall(r'uv pip install ([^`\n]+)', text)
            for name in line.split()
        }
        dists = packages_distributions()
        modules = set()
        for body in re.findall(r'```python\n(.*?)```', text, re.S):
            modules |= set(re.findall(r'^(?:from|import) (\w+)', body, re.M))
        missing = [
            module for module in sorted(modules)
            if module not in sys.stdlib_module_names and module != 'mage_ai'
            and not {d.lower() for d in dists.get(module, [module])} & (base | installed)
        ]
        self.assertEqual(missing, [])


def released_version(notes: str) -> str:
    """The newest released version: the first dated section of the release notes
    ("## MageML X.Y.Z (YYYY-MM-DD)"). An unreleased section is not one."""
    import re

    found = re.search(r'^## MageML ([0-9][0-9a-z.]*) \(\d{4}-\d{2}-\d{2}\)$', notes, re.M)
    if found is None:
        raise AssertionError('The release notes have no dated section.')
    return found.group(1)


def stale_pins(root: Path, version: str) -> list:
    """Pins of MageML and requirements-file links in the README and docs that name another
    version than version. The release pages name the versions they describe."""
    import re

    pins = re.compile(
        r'mage-ml(?:\[[a-z0-9,-]+\])?==([0-9][0-9a-z.]*)|install/v([0-9][0-9a-z.]*)/')
    stale = []
    for path in [root / 'README.md', *(root / 'docs').rglob('*.md*')]:
        relative = path.relative_to(root).as_posix()
        if relative.startswith('docs/development/releases/'):
            continue
        for number, line in enumerate(path.read_text(encoding='utf-8').splitlines(), 1):
            for match in pins.finditer(line):
                if (match.group(1) or match.group(2)) != version:
                    stale.append(f'{relative}:{number}: {match.group(0)}')
    return stale


class InstallPinsTest(unittest.TestCase):
    """The install pages pinned mage-ml==0.5.0 after 0.6.0 came out: every pin of MageML and
    every requirements file link in the docs and the README names the latest released
    version, the first dated section of the release notes. They named pyproject.toml's
    version, so from a version bump until its release the published docs told users to
    install a version PyPI did not have (I-1107). Dating the notes' section at release prep
    makes the pins follow."""

    def test_every_pin_names_the_latest_released_version(self):
        import tomllib

        notes = (ROOT / 'docs/development/release-notes.md').read_text(encoding='utf-8')
        released = released_version(notes)
        version = tomllib.loads((ROOT / 'pyproject.toml').read_text())['project']['version']
        parse = lambda text: tuple(int(part) for part in text.split('.'))  # noqa: E731
        self.assertLessEqual(parse(released), parse(version))
        stale = stale_pins(ROOT, released)
        self.assertEqual(stale, [], f'pins other than {released}')

    def test_an_unreleased_section_does_not_move_the_pins(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'docs').mkdir()
            notes = ('# Release notes\n\n## MageML 0.9.4 (unreleased)\n\n'
                     '## MageML 0.9.3 (2026-12-17)\n')
            released = released_version(notes)
            self.assertEqual(released, '0.9.3')
            (root / 'README.md').write_text('uv add "mage-ml[postgres]==0.9.4"\n')
            self.assertEqual(stale_pins(root, released),
                             ['README.md:1: mage-ml[postgres]==0.9.4'])
            (root / 'README.md').write_text('uv add "mage-ml[postgres]==0.9.3"\n')
            self.assertEqual(stale_pins(root, released), [])
            dated = notes.replace('(unreleased)', '(2026-12-20)')
            self.assertEqual(released_version(dated), '0.9.4')
