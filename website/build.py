"""
Builds the project's site: the landing page, the documentation with search, and what GitHub
Pages needs (404, sitemap, redirects). website/README.md says how to run and deploy it.

    npm ci --prefix website
    uv run --only-group website python website/build.py
    uv run --only-group website python website/build.py --serve

A deployment replaces everything GitHub Pages serves, and the package index of the releases
is there too: --index adds it (.github/workflows/website.yml).
"""
import argparse
import functools
import html
import http.server
import json
import re
import shutil
import subprocess
import sys
import threading
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import unquote

import jinja2
import yaml

WEBSITE = Path(__file__).resolve().parent
ROOT = WEBSITE.parent
sys.path.insert(0, str(WEBSITE))

import charts  # noqa: E402
import social  # noqa: E402

import docs as documentation  # noqa: E402

REPOSITORY = 'https://github.com/jospablo777/mage-ml'
ADDRESS = 'https://jospablo777.github.io'
BASE = '/mage-ml/'
FRONTEND = ROOT / 'mage_ai' / 'frontend'
MODULES = WEBSITE / 'node_modules'
# The app's icon of each type of block (BLOCK_TYPE_ICON_MAPPING), and the names it shows.
BLOCK_TYPES = {
    'data_loader': ('CubeWithArrowDown', 'Data loader'),
    'transformer': ('FrameBoxSelection', 'Transformer'),
    'data_exporter': ('CircleWithArrowUp', 'Data exporter'),
    'sensor': ('Sensor', 'Sensor'),
    'chart': ('Charts', 'Chart'),
    'custom': ('BlockGeneric', 'Custom'),
    'extension': ('Lightning', 'Extension'),
    'conditional': ('Conditional', 'Conditional'),
    'callback': ('Callback', 'Callback'),
    'markdown': ('File', 'Markdown'),
}
LANGUAGES = {'sql': 'SQL', 'rust': 'Rust', 'python': 'Python', 'r': 'R'}
FONTS = {
    'alkatra.woff2': ('alkatra', 'alkatra-latin-wght-normal.woff2'),
    'atkinson.woff2': (
        'atkinson-hyperlegible-next', 'atkinson-hyperlegible-next-latin-wght-normal.woff2',
    ),
    'atkinson-italic.woff2': (
        'atkinson-hyperlegible-next', 'atkinson-hyperlegible-next-latin-wght-italic.woff2',
    ),
    'fira-code.woff2': ('fira-code', 'fira-code-latin-wght-normal.woff2'),
}


def app_icon(name: str) -> str:
    """An icon of the app as SVG, read from its source."""
    source = _icons_source()
    found = re.search(rf'export const {name}\b.*?(?=\nexport const |\Z)', source, re.S)
    if not found:
        raise SystemExit(f'The app has no icon {name} (mage_ai/frontend/oracle/icons/index.tsx).')
    box = re.search(r"viewBox:\s*'([^']+)'", found.group(0))
    paths = ''.join(
        f'<path fill-rule="evenodd" clip-rule="evenodd" d="{path}"/>'
        for path in re.findall(r"\bd:\s*'([^']+)'", found.group(0))
    )
    return (f'<svg viewBox="{box.group(1) if box else "0 0 20 20"}" fill="currentColor" '
            f'aria-hidden="true">{paths}</svg>')


@functools.lru_cache(maxsize=None)
def _icons_source() -> str:
    return (FRONTEND / 'oracle' / 'icons' / 'index.tsx').read_text()


def moon(x: float, y: float, radius: float) -> str:
    """A disc of whole pixels, behind the crab as in the app's header, where it has one."""
    rows = []
    for row in range(int(y - radius), int(y + radius)):
        half = round((radius ** 2 - (row + 0.5 - y) ** 2) ** 0.5)
        rows.append(f'M{x - half:g} {row}h{2 * half}v1h-{2 * half}z')
    return ''.join(rows)


def crab() -> List[Tuple[str, str, str]]:
    """The app's pixel crab, Ferris as a mage: the name, the path and the color of each part."""
    source = (FRONTEND / 'oracle' / 'icons' / 'custom' / 'FerrisMage8Bit.tsx').read_text()
    parts = re.findall(
        r'\{/\* ([\w ]+) \*/\}\s*<path d="([^"]+)" fill="(#\w+)" />', source,
    )
    if len(parts) < 8:
        raise SystemExit('FerrisMage8Bit.tsx does not draw the crab as website/build.py reads it.')
    return parts


def crab_svg() -> str:
    """The crab before its moon, for the page to move each part."""
    return f'<path class="moon" d="{moon(8, 7, 9)}"/>' + ''.join(
        f'<path class="crab-{name.replace(" ", "-")}" fill="{color}" d="{path}"/>'
        for name, path, color in crab()
    )


def version(index: Optional[Path] = None) -> str:
    """The newest published version, from the package index, or the one of this checkout."""
    if index:
        wheels = json.loads((index / 'release-manifest.json').read_text())['artifacts']
        published = [w['version'] for w in wheels if w['project'] == 'mage-ml']
        final = [v for v in published if re.fullmatch(r'[\d.]+', v)]
        return max(final, key=lambda v: [int(part) for part in v.split('.')])
    text = (ROOT / 'pyproject.toml').read_text()
    return re.search(r'^version = "([^"]+)"', text, re.M).group(1)


def number(value: float) -> str:
    return f'{value:,.0f}' if value == int(value) else f'{value:,.2f}'


def cell(value, kind: str) -> str:
    """A value as ColumnAtlas shows it."""
    if value is None:
        return '<i>null</i>'
    if kind.startswith('Datetime'):
        return html.escape(str(value).replace('T', ' ').replace('.000Z', ' UTC'))
    if isinstance(value, float):
        return f'{value:.6g}' if abs(value) < 1 else f'{value:.2f}'.rstrip('0').rstrip('.')
    return html.escape(str(value))


def example() -> Dict:
    """The recorded run of website/example with the code of its blocks, as the page shows it."""
    recorded = json.loads((WEBSITE / 'data' / 'example.json').read_text())
    project = WEBSITE / 'example' / 'shop'
    for block in recorded['blocks']:
        file = next(project.glob(f'*/{block["name"]}.*'))
        block['file'] = str(file.relative_to(project))
        code = file.read_text().rstrip('\n') + '\n'
        block['code'] = documentation.code_html(code, block['language'])
        for column in block.get('columns', []):
            column['numeric'] = column['type'] != 'String' and not column['type'].startswith('Date')
            top = max(column.get('bars') or [1])
            column['heights'] = [
                0 if not bar else max(6, round(100 * bar / top)) for bar in column.get('bars', [])
            ]
            if column['name'] == 'risk':
                recorded['at_risk'] = round(dict(column['shares'])['high'] * block['rows'])
    return recorded


def project_files() -> List[Dict]:
    """The files of the example that the page explains, with their text."""
    files = yaml.safe_load((WEBSITE / 'data' / 'files.yaml').read_text())
    project = WEBSITE / 'example' / 'shop'
    for file in files:
        path = project / file['path']
        language = {'.rs': 'rust', '.py': 'python', '.sql': 'sql', '.r': 'r',
                    '.toml': 'toml'}.get(path.suffix, 'yaml')
        file['id'] = documentation.slug_of(file['path'].replace('/', '-').replace('.', '-'))
        file['code'] = documentation.code_html(path.read_text().rstrip('\n') + '\n', language)
    return files


def linked(text: str, base: str) -> str:
    """A text of data/ as HTML: [a link](page) leads to a page of the docs, or to an address."""
    def link(found: re.Match) -> str:
        name, page = found.groups()
        if not page.startswith('https://'):
            page = f'{base}docs{documentation.place("/" + page)}'
        return f'<a href="{page}">{name}</a>'

    return re.sub(r'\[([^\]]+)\]\(([^)]+)\)', link, html.escape(text, quote=False))


def rest(base: str) -> List[Dict]:
    """What else MageML does (data/rest.yaml)."""
    rows = yaml.safe_load((WEBSITE / 'data' / 'rest.yaml').read_text())
    for row in rows:
        row['text'] = linked(row['text'], base)
    return rows


def projects(base: str) -> List[Dict]:
    """The projects made with MageML (data/projects.yaml), with their charts."""
    found = charts.projects()
    for project in found:
        project['text'] = linked(project['text'], base)
    return found


KINDS = (  # folder of docs/, what a page there says MageML does with the system
    ('integrations/databases', 'blocks'),
    ('data-integrations/sources', 'sync from'),
    ('data-integrations/destinations', 'sync to'),
    ('guides/streaming/sources', 'stream from'),
    ('guides/streaming/destinations', 'stream to'),
)


def connections(pages: Dict[str, documentation.Page]) -> List[Dict]:
    """Each system the documentation has a page for, and what MageML does with it."""
    names = yaml.safe_load((WEBSITE / 'data' / 'connections.yaml').read_text())
    systems: Dict[str, Dict] = {}
    for folder, kind in KINDS:
        for slug, page in pages.items():
            if not slug.startswith(f'/{folder}/') or slug.endswith(('/overview', '/dummy', '/api')):
                continue
            name = names['same'].get(page.title, page.title)
            entry = systems.setdefault(name, {'name': name, 'kinds': []})
            # Two pages for one kind (Delta Lake on S3 and on Azure): the first one is the link.
            if kind not in dict(entry['kinds']):
                entry['kinds'].append((kind, f'{BASE}docs{documentation.place(slug)}'))
    for name, more in names['more'].items():
        entry = systems.setdefault(name, {'name': name, 'kinds': []})
        entry['kinds'] += [
            (kind, f'{BASE}docs{documentation.place(slug)}') for kind, slug in more['kinds'].items()
        ]
    unknown = set(names['first']) - set(systems)
    if unknown:
        raise SystemExit(f'data/connections.yaml: no page for {", ".join(sorted(unknown))}')
    for system in systems.values():
        system['first'] = system['name'] in names['first']
        more_words = names['words'].get(system['name'], [])
        system['words'] = ' '.join([system['name'], *more_words]).lower()
    return sorted(systems.values(), key=lambda s: s['name'].lower())


def tests_in_repository() -> int:
    """How many tests the repository has: the page rounds it down to hundreds."""
    count = 0
    for folder in ('mage_ai/tests', 'integration_tests'):
        for path in (ROOT / folder).rglob('test_*.py'):
            count += len(re.findall(r'^\s*(?:async )?def test_', path.read_text(), re.M))
    for folder in ('mage_ai/pipeline_services/service', 'rust'):
        for path in (ROOT / folder).rglob('*.rs'):
            if 'target' not in path.parts:
                count += len(re.findall(r'#\[(?:tokio::)?test\b', path.read_text()))
    return count // 100 * 100


class Builder:
    def __init__(self, out: Path, base: str = BASE, address: str = ADDRESS,
                 index: Optional[Path] = None):
        self.out, self.base, self.address, self.index = out, base, address, index
        documentation.PageConverter.base = base
        self.site = documentation.Site(ROOT / 'docs')
        self.tabs = documentation.tabs_of(self.site)
        self.urls: List[str] = []
        self.templates = jinja2.Environment(
            loader=jinja2.FileSystemLoader(WEBSITE / 'templates'),
            autoescape=jinja2.select_autoescape(['html']),
            undefined=jinja2.StrictUndefined, trim_blocks=True, lstrip_blocks=True,
        )
        self.templates.filters['number'] = number
        self.templates.globals.update(
            base=base, repository=REPOSITORY, address=address, version=version(index),
            place=documentation.place,
            block_types=BLOCK_TYPES, languages=LANGUAGES, icon=app_icon, crab=crab_svg(), cell=cell,
        )

    def write(self, path: str, text: str) -> None:
        target = self.out / path
        if target.exists():
            raise SystemExit(f'Two pages want the address {path}.')
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text)

    def page(self, path: str, template: str, **values) -> None:
        """A page at <base><path>, which is a folder with an index.html."""
        canonical = f'{self.address}{self.base}{path}'
        text = self.templates.get_template(template).render(canonical=canonical, **values)
        self.write(f'{path}index.html', text)
        self.urls.append(canonical)

    def build(self) -> None:
        shutil.rmtree(self.out, ignore_errors=True)
        self.assets()
        markdown = documentation.markdown(self.site.docs)
        pages = {
            slug: documentation.render(self.site, slug, markdown) for slug in self.site.pages
        }
        self.landing(pages)
        self.manual(pages)
        self.redirects(pages)
        self.write('404.html', self.templates.get_template('404.html').render(
            canonical=f'{self.address}{self.base}404.html',
        ))
        self.write('sitemap.xml', '<?xml version="1.0" encoding="UTF-8"?>\n'
                   '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
                   + ''.join(f'<url><loc>{html.escape(url)}</loc></url>\n' for url in self.urls)
                   + '</urlset>\n')
        self.write('.nojekyll', '')

    def assets(self) -> None:
        assets = self.out / 'assets'
        shutil.copytree(WEBSITE / 'assets', assets)
        shutil.copytree(WEBSITE / 'images', assets / 'images')
        (assets / 'fonts').mkdir()
        for name, (package, file) in FONTS.items():
            source = MODULES / '@fontsource-variable' / package
            if not source.is_dir():
                raise SystemExit('The fonts are not installed: npm ci --prefix website')
            shutil.copy(source / 'files' / file, assets / 'fonts' / name)
            shutil.copy(source / 'LICENSE', assets / 'fonts' / f'{package}.LICENSE.txt')
        shutil.copy(MODULES / 'mermaid' / 'dist' / 'mermaid.min.js', assets / 'js')
        shutil.copy(ROOT / 'docs' / 'favicons' / 'mageml.svg', assets / 'favicon.svg')
        for theme in ('light', 'dark'):
            shutil.copy(ROOT / 'docs' / 'logo' / f'mageml-{theme}.svg', assets / 'images')
        images = assets / 'images'
        social.draw(
            images / 'social.png', assets / 'fonts', images / 'mageml-dark.svg',
            [(moon(8, 7, 9), ''), *((path, color) for _, path, color in crab())],
        )
        # The files the documentation serves: images, diagrams, downloads.
        for path in self.site.docs.rglob('*'):
            parts = path.relative_to(self.site.docs).parts
            if not path.is_file() or 'node_modules' in parts or parts[0] in ('snippets', 'logo'):
                continue
            if path.suffix in ('.md', '.mdx', '.json', '.sh', '.js', '.css') and len(parts) == 1:
                continue
            if path.suffix not in ('.md', '.mdx'):
                target = self.out / 'docs' / Path(*parts)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(path, target)

    def landing(self, pages: Dict[str, documentation.Page]) -> None:
        run = example()
        # What the Run button plays back: each block's seconds and what it printed.
        recorded = json.dumps({
            'blocks': [{key: block[key] for key in ('name', 'seconds', 'log', 'tests')}
                       for block in run['blocks']],
            'summary': run['summary'],
        }).replace('<', '\\u003c')
        self.page(
            '', 'landing.html', example=run, recorded=recorded, files=project_files(),
            messages=yaml.safe_load((WEBSITE / 'data' / 'messages.yaml').read_text()),
            connections=connections(pages), rest=rest(self.base), tests=tests_in_repository(),
            ways=charts.ways(), staggered=charts.staggered(), projects=projects(self.base),
        )

    def manual(self, pages: Dict[str, documentation.Page]) -> None:
        listed = {slug for tab in self.tabs for slug in tab['pages']}
        others = sorted(slug for slug in pages if slug not in listed)
        self.page('docs/', 'docs_home.html', tabs=self.tabs, pages=pages, others=others)
        for slug, page in pages.items():
            tab = next((t for t in self.tabs if slug in t['pages']), None)
            order = tab['pages'] if tab else []
            at = order.index(slug) if tab else -1
            self.page(
                f'docs{documentation.place(slug)}', 'docs.html',
                page=page, pages=pages, tabs=self.tabs, tab=tab,
                trail=trail(tab['groups'], slug) if tab else [], shelf=shelf(slug),
                before=pages[order[at - 1]] if at > 0 else None,
                after=pages[order[at + 1]] if tab and at + 1 < len(order) else None,
            )

    def redirects(self, pages: Dict[str, documentation.Page]) -> None:
        """The addresses pages had before, as pages that lead to where they are now."""
        template = self.templates.get_template('redirect.html')
        for source in self.site.redirects:
            slug = self.site.target(source)
            if slug and source not in pages and ':' not in source and '*' not in source:
                target = f'{self.base}docs{documentation.place(slug)}'
                self.write(
                    f'docs{documentation.place(source)}index.html',
                    template.render(target=target, canonical=f'{self.address}{target}'),
                )

    def search(self) -> None:
        """The search index (Pagefind), over the documentation."""
        subprocess.run(
            [str(MODULES / '.bin' / 'pagefind'), '--site', str(self.out), '--quiet'], check=True,
        )

    def add_index(self) -> None:
        """The package index beside the site, byte for byte as the release published it."""
        for path in self.index.rglob('*'):
            name = path.relative_to(self.index)
            if not path.is_file() or name == Path('.nojekyll'):
                continue
            if (self.out / name).exists():
                raise SystemExit(f'{name} is in the package index and in the site.')
            (self.out / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(path, self.out / name)


def shelf(slug: str) -> str:
    """Where a page that is not in the navigation belongs: the search says it."""
    if slug.startswith(('/development/release', '/about/release')):
        return 'Release notes'
    inside = slug.startswith(('/development/', '/decisions/', '/design/'))
    return 'How MageML is made' if inside else ''


def trail(groups: List, slug: str) -> List[str]:
    """The groups that hold a page, from the outside in: they are open in the sidebar."""
    for group in groups:
        for page in group.get('pages', []):
            if isinstance(page, str) and '/' + page.lstrip('/') == slug:
                return [group['group']]
            if isinstance(page, dict):
                inside = trail([page], slug)
                if inside:
                    return [group['group'], *inside]
    return []


def problems(out: Path, base: str = BASE) -> List[str]:
    """Links and images of the built site that lead nowhere, anchors included."""
    found = []
    # Compared by name: a Mac opens a file whose case is wrong, and GitHub Pages doesn't.
    names = {path.relative_to(out).as_posix() for path in out.rglob('*') if path.is_file()}
    texts = {name: (out / name).read_text() for name in names if name.endswith('.html')}
    anchors = {
        name: set(re.findall(r'\s(?:id|name)="([^"]+)"', text)) for name, text in texts.items()
    }

    def file_of(address: str) -> Optional[str]:
        name = unquote(address[len(base):])
        name += 'index.html' if not name or name.endswith('/') else ''
        return name if name in names else None

    for page, text in sorted(texts.items()):
        for link in re.findall(r'\s(?:href|src|srcset|poster)="([^"]*)"', text):
            address, _, anchor = html.unescape(link).partition('#')
            if re.match(r'^[a-z][a-z0-9+.-]*:', address, re.I) or address.startswith('//'):
                continue
            if address and not address.startswith(base):
                found.append(f'{page}: {link} (outside {base})')
                continue
            target = file_of(address) if address else page
            if target is None:
                found.append(f'{page}: {link}')
            elif anchor and target in anchors and unquote(anchor) not in anchors[target]:
                found.append(f'{page}: {link} (no such heading)')
    return found


def refused(out: Path) -> List[str]:
    """What GitHub Pages does not serve, or serves otherwise than this computer."""
    found = []
    seen: Dict[str, str] = {}
    size = 0
    for path in sorted(out.rglob('*')):
        name = path.relative_to(out).as_posix()
        if path.is_symlink():
            found.append(f'{name}: a link to another file')
        elif path.is_file():
            size += path.stat().st_size
        if path.name.startswith('.') and name != '.nojekyll':
            found.append(f'{name}: files that start with a dot are left out of the upload')
        if re.search(r'["#%:<>|*?\\\r\n]', name):
            found.append(f'{name}: a character that an upload or an address does not take')
        same = seen.setdefault(name.lower(), name)
        if same != name:
            found.append(f'{name}: the same address as {same} but for its case')
    if size > 1_000_000_000:
        found.append(f'{size / 1e9:.1f} GB: a site has at most 1 GB')
    return found


def serve(out: Path, base: str, port: int) -> None:
    class Handler(http.server.SimpleHTTPRequestHandler):
        def translate_path(self, path: str) -> str:
            path = path.split('?')[0].split('#')[0]
            inside = unquote(path[len(base):]) if path.startswith(base) else 'missing'
            return str(out / inside)

        def send_error(self, code: int, *args, **options) -> None:
            """The site's own page for an address that is not there, as GitHub Pages does."""
            if code != 404:
                super().send_error(code, *args, **options)
                return
            page = (out / '404.html').read_bytes()
            self.send_response(404)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.send_header('Content-Length', str(len(page)))
            self.end_headers()
            self.wfile.write(page)

        def log_message(self, *args) -> None:
            pass

    server = http.server.ThreadingHTTPServer(('127.0.0.1', port), Handler)
    print(f'http://127.0.0.1:{port}{base}')
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        thread.join()
    except KeyboardInterrupt:
        server.shutdown()


def main() -> int:
    parser = argparse.ArgumentParser(description='Build the MageML site.')
    parser.add_argument('--out', type=Path, default=WEBSITE / 'dist')
    parser.add_argument('--no-search', action='store_true', help='leave the search index out')
    parser.add_argument('--index', type=Path, help='the published package index, a folder that '
                        'scripts/release/published_site.py wrote, to serve beside the site')
    parser.add_argument('--serve', action='store_true', help='serve it when it is built')
    parser.add_argument('--port', type=int, default=4321)
    options = parser.parse_args()
    if options.index and not (options.index / 'release-manifest.json').is_file():
        parser.error(f'{options.index} has no release-manifest.json')
    builder = Builder(options.out, index=options.index)
    builder.build()
    found = problems(options.out)
    if not options.no_search:
        builder.search()
    if options.index:
        builder.add_index()
    found += refused(options.out)
    for problem in found:
        print(problem, file=sys.stderr)
    print(f'Wrote {len(builder.urls)} pages to {options.out}')
    if options.serve:
        serve(options.out, builder.base, options.port)
    return 1 if found else 0


if __name__ == '__main__':
    raise SystemExit(main())
