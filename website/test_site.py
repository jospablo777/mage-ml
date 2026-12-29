"""
Tests of the site: what the pages say is true, every link leads somewhere, and what goes up is
what GitHub Pages can serve. The Website workflow runs them before it builds.

    npm ci --prefix website
    uv run --only-group website python -m unittest discover -s website
"""
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from html import unescape
from pathlib import Path

import yaml

WEBSITE = Path(__file__).resolve().parent
ROOT = WEBSITE.parent
sys.path[:0] = [str(WEBSITE), str(WEBSITE / 'example'), str(ROOT / 'scripts' / 'docs')]

# isort takes `build` for an installed package where the checkout has no build/ folder.
# isort: off
import build  # noqa: E402
import charts  # noqa: E402
import docs as documentation  # noqa: E402
import record  # noqa: E402
from export_markdown import FENCE, front_matter  # noqa: E402
# isort: on


def text_of(html: str) -> str:
    """What a reader sees of a page: its text without tags, on one line."""
    html = re.sub(r'<(script|style)\b.*?</\1>', ' ', html, flags=re.S)
    return re.sub(r'\s+', ' ', unescape(re.sub(r'<[^>]+>', '', html)))


def folder(test: unittest.TestCase) -> Path:
    made = tempfile.TemporaryDirectory()
    test.addCleanup(made.cleanup)
    return Path(made.name).resolve()


class ConverterTest(unittest.TestCase):
    """A page of docs/ as HTML."""

    def page(self, body: str, **others) -> documentation.Page:
        docs = folder(self)
        (docs / 'docs.json').write_text(json.dumps({'navigation': {'tabs': []}}))
        for name, text in {'page.mdx': body, 'other.mdx': 'Text.', **others}.items():
            (docs / name).parent.mkdir(parents=True, exist_ok=True)
            (docs / name).write_text(f'---\ntitle: "{Path(name).stem}"\n---\n{text}\n')
        documentation.PageConverter.base = '/mage-ml/'
        site = documentation.Site(docs)
        return documentation.render(site, '/page', documentation.markdown(docs))

    def test_components_are_html_and_their_text_is_still_markdown(self):
        body = self.page(
            '<Warning>\nMind the **gap**.\n</Warning>\n\n<Tabs>\n<Tab title="SQL">\n'
            '```sql\nSELECT 1\n```\n</Tab>\n<Tab title="R">\nText.\n</Tab>\n</Tabs>\n').body
        self.assertIn('<div class="callout warning">', body)
        self.assertIn('Mind the <strong>gap</strong>.', body)
        tabs = re.findall(r'data-title="(\w+)">\s*<p class="tab-title"', body)
        self.assertEqual(tabs, ['SQL', 'R'])
        self.assertIn('class="language-sql"', body)
        self.assertEqual(body.count('<div'), body.count('</div>'))

    def test_code_in_a_list_does_not_swallow_the_rest_of_the_page(self):
        body = self.page(
            '1. Install:\n\n   ```bash\n   uv add mage-ml\n   ```\n\n2. Run it.\n\n## After\n').body
        self.assertEqual(body.count('<pre'), 1)
        self.assertIn('<h2 id="after">', body)
        self.assertEqual(body.count('<li>'), 2)

    def test_links_lead_to_the_pages_of_the_site(self):
        body = self.page('[a](/other) [b](/other#part) [c](https://example.com) [d](/cli/index)\n',
                         **{'cli/index.mdx': 'Text.'}).body
        self.assertEqual(re.findall(r'href="([^"]+)"', body), [
            '/mage-ml/docs/other/', '/mage-ml/docs/other/#part', 'https://example.com',
            '/mage-ml/docs/cli/'])

    def test_an_image_of_another_site_is_left_out(self):
        body = self.page('![logo](https://logos.example.com/a.png)\n\n'
                         '<img src="https://notgithub.com/a.png" />\n\n'
                         '![mine](https://github.com/user/repo/raw/main/b.png)\n').body
        self.assertEqual(re.findall(r'src="([^"]+)"', body),
                         ['https://github.com/user/repo/raw/main/b.png'])

    def test_two_headings_of_one_name_have_two_anchors_and_a_corner_is_no_header(self):
        page = self.page('## Use\n\n### Use\n\n|  | a |\n| --- | --- |\n| b | 1 |\n')
        self.assertEqual([anchor for _, anchor, _ in page.toc], ['use', 'use-1'])
        self.assertNotIn('<th></th>', page.body)


class ChecksTest(unittest.TestCase):
    """What stops a deployment."""

    def setUp(self):
        self.out = folder(self) / 'site'
        self.write('index.html', '')
        self.write('docs/page/index.html', '<h2 id="part">Part</h2>')

    def write(self, name: str, text: str) -> None:
        (self.out / name).parent.mkdir(parents=True, exist_ok=True)
        (self.out / name).write_text(text)

    def problems(self, link: str) -> list:
        self.write('index.html', f'<a href="{link}">x</a>')
        return build.problems(self.out, '/mage-ml/')

    def test_a_link_that_leads_nowhere_is_found(self):
        for link in ('/mage-ml/', '/mage-ml/docs/page/', '/mage-ml/docs/page/#part',
                     'https://example.com', 'mailto:a@example.com'):
            self.assertEqual(self.problems(link), [], link)
        for link in (
            '/mage-ml/docs/missing/', '/mage-ml/docs/page/#other', '/docs/page/',
            # A Mac opens it, and GitHub Pages does not.
            '/mage-ml/docs/Page/',
            # Served only through a redirect.
            '/mage-ml/docs/page',
        ):
            self.assertEqual(len(self.problems(link)), 1, link)

    def test_what_github_pages_does_not_serve_is_found(self):
        self.write('.nojekyll', '')
        self.assertEqual(build.refused(self.out), [])
        os.symlink(self.out / 'index.html', self.out / 'link.html')
        self.write('docs/.hidden/index.html', '')
        self.write('docs/a:b.html', '')
        self.write('docs/Page.html', '')
        self.write('docs/page.html', '')
        found = ' | '.join(build.refused(self.out))
        self.assertIn('link.html: a link to another file', found)
        self.assertIn('docs/.hidden: files that start with a dot', found)
        self.assertIn('docs/a:b.html: a character', found)
        if len(list((self.out / 'docs').glob('[Pp]age.html'))) == 2:  # not on a Mac's disk
            self.assertIn('docs/page.html: the same address as docs/Page.html', found)


class PackageIndexTest(unittest.TestCase):
    """The index of the releases goes up with the site, as the release published it."""

    def setUp(self):
        self.index = folder(self) / 'index'
        self.files = {
            'release-manifest.json': json.dumps({'artifacts': [
                {'project': 'mage-ml', 'version': '0.9.8.1'},
                {'project': 'mage-ml', 'version': '0.9.12'},
                {'project': 'mage-ml', 'version': '0.10.0rc1'},
                {'project': 'mageml-engine', 'version': '9.0.0'},
            ]}),
            'simple/mage-ml/index.html': '<a href="https://example.com/a.whl">a</a>\r\n',
            'install/v0.9.12/base.txt': 'mage-ml==0.9.12',
        }
        for name, text in self.files.items():
            (self.index / name).parent.mkdir(parents=True, exist_ok=True)
            (self.index / name).write_bytes(text.encode())
        (self.index / '.nojekyll').touch()

    def test_the_site_names_the_newest_published_version(self):
        self.assertEqual(build.version(self.index), '0.9.12')
        self.assertRegex(build.version(), r'^\d+\.\d+\.\d+')

    def test_it_goes_up_byte_for_byte_and_never_over_a_page(self):
        out = folder(self) / 'site'
        builder = build.Builder(out, index=self.index)
        builder.write('index.html', 'the page')
        builder.write('.nojekyll', '')
        builder.add_index()
        for name, text in self.files.items():
            self.assertEqual((out / name).read_bytes(), text.encode(), name)
        with self.assertRaises(SystemExit):
            builder.add_index()
        with self.assertRaises(SystemExit):
            builder.write('index.html', 'a second page at this address')


class SiteTest(unittest.TestCase):
    """The whole site, built."""

    @classmethod
    def setUpClass(cls):
        if not build.MODULES.is_dir():
            raise unittest.SkipTest('needs the fonts: npm ci --prefix website')
        cls.made = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.made.cleanup)
        cls.out = Path(cls.made.name).resolve() / 'site'
        cls.builder = build.Builder(cls.out)
        cls.builder.build()
        cls.landing = (cls.out / 'index.html').read_text()
        cls.text = text_of(cls.landing)

    def test_every_link_leads_somewhere_and_pages_can_serve_it(self):
        self.assertEqual(build.problems(self.out), [])
        self.assertEqual(build.refused(self.out), [])
        self.assertTrue((self.out / '404.html').is_file())

    def test_every_page_of_the_docs_keeps_its_headings(self):
        """One heading that is missing means that a page swallowed its end."""
        site = self.builder.site
        self.assertGreater(len(site.pages), 400)
        markdown = documentation.markdown(site.docs)
        for slug, source in site.pages.items():
            meta, body = front_matter(source.read_text())
            if '<Snippet' in body or '<Update' in body:  # they bring headings of their own
                continue
            expected, fence = 0, ''
            for line in body.splitlines():
                mark = FENCE.match(line)
                if mark and not fence:
                    fence = mark.group(2)
                elif mark and line.strip().startswith(fence) and not line.strip(' `~'):
                    fence = ''
                elif not fence and re.match(r'\s*(#{1,6}\s+\S|<h[1-6]\b)', line):
                    expected += 1
            # The one a page starts with is its title, when it has no other.
            expected -= not meta.get('title') and bool(re.match(r'\s*#\s', body))
            page = documentation.render(site, slug, markdown)
            with self.subTest(page=slug):
                self.assertEqual(len(re.findall(r'<h[1-6][ >]', page.body)), expected)

    def test_the_numbers_are_the_ones_of_the_documentation(self):
        measured = charts.measurements()
        page = (ROOT / 'docs' / f'{measured["ways"]["page"]}.mdx').read_text()
        columns = {'Block by block': 1, 'Fused and compiled': 2, 'Exported service': 3}
        for row in measured['ways']['rows']:
            for language, seconds in row['seconds'].items():
                there = re.search(rf'^\| {language} \| 3,000,000 \| (.+) \|$', page, re.M).group(1)
                self.assertEqual(float(there.split(' | ')[columns[row['name']]]), seconds)
                self.assertIn(f'{language}: {seconds} s', self.landing)
        # "... the pandas pipeline took 0.68 seconds. With one or two Rust blocks it took ..."
        told = re.search(
            r'the pandas pipeline took .+? all in Rust\s+[\d.]+\d', page, re.S).group(0)
        none, one, two, *others = measured['staggered']['seconds']
        self.assertEqual(one, two)
        self.assertEqual([float(n) for n in re.findall(r'\d\.\d+', told)], [none, one, *others])
        for claim in measured['claims']:
            with self.subTest(claim=claim['text']):
                self.assertIn(claim['text'], self.text)
                self.assertIn(claim['there'], (ROOT / 'docs' / f'{claim["page"]}.mdx').read_text())

    def test_the_projects_say_what_their_tutorials_say(self):
        """data/projects.yaml keeps the words of each tutorial that give the numbers."""
        section = self.landing.split('id="real_projects"')[1].split('</section>')[0]
        body = text_of(section.split('<div class="block-body">')[1])
        numbers = re.compile(r'\d+(?:\.\d+)?')
        there = ' '.join(words for project in charts.projects() for words in project['there'])
        known = {float(number) for number in numbers.findall(there)}
        for project in charts.projects():
            self.assertIn(project['title'], body)
            body = body.replace(project['title'], '')
        shown = numbers.findall(body)
        self.assertGreater(len(shown), 15)
        for number in shown:
            self.assertIn(float(number), known)
        drawn = re.findall(r'<span class="bottles"[^>]*>(.*?)</span>', section)
        counted = [row['value'] for project in charts.projects() for row in project['chart']['rows']
                   if project['chart']['unit'] == 'bottles']
        self.assertEqual([row.count('<i') for row in drawn], [math.ceil(n) for n in counted])

    def test_the_text_says_what_the_example_did(self):
        blocks = {block['name']: block for block in build.example()['blocks']}
        columns = {(name, column['name']): column for name, block in blocks.items()
                   for column in block.get('columns', [])}
        kept, log = blocks['load_orders']['rows'], ' '.join(blocks['load_orders']['log'])
        dropped = int(re.search(r'(\d+) rows that broke', log).group(1))
        amount, dollars = columns['load_orders', 'amount'], columns['clean_orders', 'amount_usd']
        mean, median = f'{amount["mean"]:,.0f}', f'{amount["median"]:.0f}'
        risk = columns['churn_score', 'risk']
        for said in (
            f'the {dropped} without an amount go to quarantine and the other {kept:,} go on',
            f'{dropped} orders came without an amount',
            f'{kept + dropped:,} orders from a sample shop',
            f'The average order of this shop is {mean} and the median is {median}',
            f'After it, the average is {dollars["mean"]:.0f}',
            f'R receives {blocks["churn_score"]["rows"]:,} rows',
        ):
            self.assertIn(said, self.text)
        colones = dict(columns['load_orders', 'currency']['shares'])['CRC']
        self.assertAlmostEqual(colones, 0.1, delta=0.01)  # "one order in ten"
        at_risk = round(dict(risk['shares'])['high'] * blocks['churn_score']['rows'])
        self.assertIn(f'{at_risk} customers may not come back', self.landing)

    def test_the_code_on_the_page_is_the_code_that_ran(self):
        """record.py keeps a digest of the project: an edit after it asks for a new recording."""
        recorded = json.loads((WEBSITE / 'data' / 'example.json').read_text())
        self.assertEqual(recorded['sources'], record.sources_of(record.SHOP))

    def test_the_sections_are_a_pipeline(self):
        order = re.findall(r'<section class="block \w+" id="(\w+)"', self.landing)
        numbers = re.findall(r'EN · block (\d+) of (\d+)', self.landing)
        self.assertEqual(numbers, [(str(n + 1), str(len(order))) for n in range(len(order))])
        summary = re.search(r'data-summary[^>]*>(.*?)</pre>', self.landing, re.S).group(1)
        self.assertEqual(re.findall(r'^(\w+)\s+-$', summary, re.M), order)
        self.assertEqual(len(order), 13)
        self.assertIn('thirteen blocks', self.text)

    def test_a_page_asks_nothing_of_another_site(self):
        """The landing page says so. The docs may show an image that GitHub serves."""
        for path in self.out.rglob('*.html'):
            html = path.read_text()
            asked = re.findall(r'<(?:script|img|iframe|video|source)\b[^>]*?\ssrc="([^"]+)"', html)
            asked += [
                href for rel, href in re.findall(r'<link rel="([\w ]+)" href="([^"]+)"', html)
                if rel != 'canonical'
            ]
            for address in asked:
                inside = path.relative_to(self.out)
                self.assertTrue(documentation.ours(address), f'{inside}: {address}')
                if inside.parts[0] != 'docs':
                    self.assertTrue(address.startswith('/mage-ml/'), f'{inside}: {address}')

    def test_the_picture_of_a_link_has_the_size_it_says(self):
        self.assertEqual(documentation.size_of(self.out / 'assets/images/social.png'), (1200, 630))

    def test_the_writing(self):
        for path in [*(WEBSITE / 'templates').iterdir(), *(WEBSITE / 'data').glob('*.yaml')]:
            self.assertNotIn('\u2014', path.read_text(), path.name)


class DeploymentTest(unittest.TestCase):
    """.github/workflows/website.yml, the only one that deploys to GitHub Pages."""

    def setUp(self):
        self.workflows = {
            path.name: path.read_text() for path in (ROOT / '.github' / 'workflows').glob('*.yml')
        }
        self.website = yaml.safe_load(self.workflows['website.yml'])

    def test_a_change_to_what_the_site_is_made_of_builds_it(self):
        for event in ('push', 'pull_request'):
            paths = self.website[True][event]['paths']  # YAML reads the key `on` as true
            for needed in ('website/**', 'docs/**', 'mage_ai/frontend/oracle/icons/**',
                           'scripts/docs/export_markdown.py', 'scripts/release/published_site.py'):
                self.assertIn(needed, paths, event)
        self.assertEqual(self.website[True]['push']['branches'], ['main'])

    def test_only_this_workflow_deploys_and_the_release_calls_it(self):
        for name, text in self.workflows.items():
            deploys = any(step in text for step in (
                'deploy_pages.py --artifact-id', 'actions/deploy-pages',
                'actions/upload-pages-artifact'))
            self.assertEqual(deploys, name == 'website.yml', name)
        pages = yaml.safe_load(self.workflows['release.yml'])['jobs']['pages']
        self.assertEqual(pages['uses'], './.github/workflows/website.yml')
        self.assertEqual(pages['with'], {'release': '${{ inputs.tag }}'})
        # A called job gets at most what its caller gives.
        for job in self.website['jobs'].values():
            self.assertLessEqual(job['permissions'].items(), pages['permissions'].items())

    def test_nothing_is_deployed_without_the_checks_or_from_a_pull_request(self):
        build_job, deploy = self.website['jobs']['build'], self.website['jobs']['deploy']
        commands = '\n'.join(str(step.get('run', '')) for step in build_job['steps'])
        self.assertLess(commands.index('unittest discover'), commands.index('website/build.py'))
        self.assertIn('--index', commands)
        self.assertEqual(deploy['needs'], 'build')
        self.assertEqual(deploy['if'], "github.event_name != 'pull_request'")

    def test_its_actions_are_pinned_and_it_keeps_no_cache(self):
        steps = [step for job in self.website['jobs'].values() for step in job['steps']]
        for step in steps:
            if 'uses' in step:
                self.assertRegex(step['uses'], r'@[0-9a-f]{40}$')
                self.assertNotIn('actions/cache', step['uses'])
        options = {
            step['uses'].split('@')[0]: step.get('with', {}) for step in steps if 'uses' in step
        }
        self.assertIs(options['astral-sh/setup-uv']['enable-cache'], False)
        self.assertIs(options['actions/setup-node']['package-manager-cache'], False)

    def test_no_workflow_reads_the_index_from_the_live_site(self):
        """An error of the live site passed for "no release yet"."""
        for name, text in self.workflows.items():
            self.assertNotRegex(text, r'curl[^\n]*release-manifest\.json', name)


class ScriptsTest(unittest.TestCase):
    def test_the_scripts_parse(self):
        node = shutil.which('node')
        if not node:
            self.skipTest('no node')
        for script in (WEBSITE / 'assets' / 'js').glob('*.js'):
            done = subprocess.run([node, '--check', str(script)], capture_output=True, text=True)
            self.assertEqual(done.returncode, 0, done.stderr)


if __name__ == '__main__':
    unittest.main()
