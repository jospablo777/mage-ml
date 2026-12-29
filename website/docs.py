"""
The documentation as HTML pages: the Mintlify pages of docs/ go through the converter that
writes docs-md/ (scripts/docs/export_markdown.py), with components as HTML instead of what
GitHub shows, then through markdown-it. website/build.py puts each one in the template.
"""
import html
import re
import sys
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Tuple

from markdown_it import MarkdownIt
from markdown_it.token import Token
from PIL import Image
from pygments import highlight
from pygments.formatters import HtmlFormatter
from pygments.lexers import get_lexer_by_name
from pygments.util import ClassNotFound

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts' / 'docs'))

from export_markdown import (  # noqa: E402
    CALLOUTS,
    Converter,
    Site,
    attributes,
    front_matter,
    title_of,
)

LABELS = {
    'Note': 'Note', 'Info': 'Note', 'Callout': 'Note', 'Tip': 'Tip', 'Check': 'Tip',
    'Warning': 'Warning',
}
LANGUAGES = {
    'sh': 'bash', 'shell': 'bash', 'zsh': 'bash', 'curl': 'bash', 'env': 'bash', 'yml': 'yaml',
    'rs': 'rust', 'py': 'python', 'js': 'javascript', 'ts': 'typescript', 'tf': 'hcl',
    'terraform': 'hcl', 'docker': 'dockerfile', 'Dockerfile': 'dockerfile', 'txt': 'text',
    'mermaidjs': 'mermaid', '': 'text',
}
NAMES = {
    'bash': 'Terminal', 'python': 'Python', 'rust': 'Rust', 'r': 'R', 'sql': 'SQL',
    'yaml': 'YAML', 'toml': 'TOML', 'json': 'JSON', 'dockerfile': 'Dockerfile', 'hcl': 'HCL',
    'javascript': 'JavaScript', 'typescript': 'TypeScript', 'html': 'HTML', 'ini': 'INI',
}


def code_html(text: str, language: str) -> str:
    """The code with a <span> per token, for the colors of assets/css/code.css."""
    language = LANGUAGES.get(language, language)
    try:
        lexer = get_lexer_by_name(language, stripnl=False)
    except ClassNotFound:
        return html.escape(text)
    return highlight(text, lexer, HtmlFormatter(nowrap=True))


def code_block(text: str, language: str, title: str = '') -> str:
    language = LANGUAGES.get(language, language)
    name = title or NAMES.get(language, '')
    head = f'<div class="code-head"><span>{html.escape(name)}</span></div>' if name else ''
    # tabindex: a keyboard reaches the end of a long line by scrolling the block.
    return (
        f'<div class="code" data-title="{html.escape(name, quote=True)}">{head}'
        f'<pre tabindex="0"><code class="language-{html.escape(language, quote=True)}">'
        f'{code_html(text, language)}</code></pre></div>\n'
    )


def slug_of(text: str) -> str:
    """The anchor GitHub gives a heading, which the pages' links use."""
    text = re.sub(r'[^\w\- ]', '', text.strip().lower())
    return text.replace(' ', '-')


def place(slug: str) -> str:
    """The folder of a page under docs/, with its anchor: /cli/index is served at /cli/."""
    page, _, anchor = slug.partition('#')
    return re.sub(r'/index$', '', page) + '/' + (f'#{anchor}' if anchor else '')


def ours(source: str) -> bool:
    """Whether the site shows an image: its own, or one GitHub serves, as it serves the site.
    A logo or a picture hotlinked from another site would tell that site who reads."""
    return not re.match(r'^([a-z][a-z0-9+.-]*:)?//', source, re.I) or bool(
        re.match(r'^https://([\w-]+\.)*(github\.com|github\.io|githubusercontent\.com)/', source)
    )


@lru_cache(maxsize=None)
def size_of(path: Path) -> Optional[Tuple[int, int]]:
    """An image's width and height, so that the page keeps its place while it loads."""
    if path.suffix == '.svg':
        text = path.read_text(errors='replace')[:2000]
        box = re.search(r'viewBox="[\d.\s-]*?([\d.]+)\s+([\d.]+)"', text)
        return (round(float(box.group(1))), round(float(box.group(2)))) if box else None
    try:
        with Image.open(path) as image:
            return image.size
    except OSError:
        return None


class PageConverter(Converter):
    """Components as HTML, and links to the site's own addresses."""

    base = '/'  # where the site is served, set by build.py: /mage-ml/

    def __init__(self, site: Site, source: Path, out_file: Path):
        super().__init__(site, source, out_file)
        # Spaces before each line: a component inside a list stays inside it.
        self.margin = ''
        self.margins: List[str] = []

    @staticmethod
    def rewrite(url: str, site: Site, out_file: Path, source: Optional[Path] = None) -> str:
        if re.match(r'^[a-z][a-z0-9+.-]*:', url, re.I) or url.startswith(('//', '#')) or not url:
            return url
        path, _, anchor = url.partition('#')
        anchor = '#' + anchor if anchor else ''
        if not path.startswith('/'):
            if source is None:
                return url
            beside = (source.parent / path).resolve()
            if not beside.is_relative_to(site.docs.resolve()):
                return url
            path = '/' + str(beside.relative_to(site.docs.resolve()))
        file = site.docs / path.lstrip('/')
        if file.is_file() and file.suffix not in ('.md', '.mdx'):
            return f'{PageConverter.base}docs{path}{anchor}'
        slug = site.target(re.sub(r'\.mdx?$', '', path))
        return f'{PageConverter.base}docs{place(slug)}{anchor}' if slug else url

    def fence_info(self, info: str) -> str:
        return info

    @property
    def quote(self) -> str:
        return ''

    def emit(self, line: str = '') -> None:
        self.output.append(self.margin + line if line.strip() else '')

    def block(self, *lines: str) -> None:
        """HTML on lines of its own, so that the Markdown around it is still Markdown."""
        self.emit()
        for line in lines:
            self.emit(line)
        self.emit()

    def convert(self, text: str) -> str:
        return super().convert(front_matter(text)[1])

    def tag(self, line: str) -> bool:
        if self.stack and self.stack[-1][1] is None and line:
            self.stack[-1][1] = self.indent
        single = re.match(r'^<(\w+)([^>]*)>(.+)</\1>$', line)
        if single and single.group(1) in CALLOUTS:
            self.open(single.group(1), {}, False)
            self.emit(self.links(single.group(3).strip()))
            self.close(single.group(1))
            return True
        video = re.match(r'^<(iframe|video)\b(.*)', line)
        if video:
            source = re.search(r'src="([^"]+)"', line)
            title = re.search(r'title="([^"]+)"', line)
            self.video(source.group(1) if source else '', title.group(1) if title else '')
            return True
        if re.match(r'^<img\b', line) and not any(name == 'Frame' for name, _ in self.stack):
            attrs = attributes(line[4:].rstrip('/>'))
            attrs['src'] = self.url(attrs.get('src', ''), self.source)
            if ours(attrs['src']):
                self.block('<p>' + self.image(attrs) + '</p>')
            return True
        return super().tag(line)

    def video(self, source: str, title: str) -> None:
        if 'youtube' in source or 'loom' in source:
            # A link and not a player: the site asks nothing of another one until a click.
            watch = source.replace('/embed/', '/watch?v=') if 'youtube' in source else source
            self.block(f'<p class="video-link"><a href="{html.escape(watch, quote=True)}">'
                       f'Video: {html.escape(title or "watch it")}</a></p>')
        elif source:
            self.block(f'<video controls preload="none" src="{html.escape(source, quote=True)}">'
                       '</video>')

    def image(self, attrs: Dict[str, str], theme: str = '') -> str:
        source = attrs.get('src', '')
        size = None
        local = f'{self.base}docs/'
        if source.startswith(local):
            size = size_of(self.site.docs / source[len(local):].split('#')[0])
        width = f' width="{size[0]}" height="{size[1]}"' if size else ''
        shown = f' class="only-{theme}"' if theme else ''
        return (
            f'<img{shown} src="{html.escape(source, quote=True)}" '
            f'alt="{html.escape(attrs.get("alt", ""), quote=True)}"{width} loading="lazy" '
            'decoding="async" />'
        )

    def open(self, name: str, attrs: Dict[str, str], self_closing: bool) -> None:
        if name == 'Snippet':
            margin, self.margin = self.margin, self.margin + ' ' * self.offset()
            super().open(name, attrs, self_closing)
            self.margin = margin
            return
        if name == 'ProOnly':
            self.block('<div class="callout note"><p class="callout-title">Note</p>')
            self.block("Not included in MageML: this describes a feature of Mage Pro, Mage's "
                       'managed product.')
            self.block('</div>')
            return
        self.margins.append(self.margin)
        self.margin += ' ' * self.offset()
        title = html.escape(attrs.get('title', ''))
        if name in CALLOUTS:
            label = LABELS[name]
            self.block(f'<div class="callout {label.lower()}">'
                       f'<p class="callout-title">{label}</p>')
        elif name in ('Accordion', 'Expandable'):
            self.block(f'<details class="accordion"><summary>{title or "Details"}</summary>')
        elif name == 'Steps':
            self.block('<ol class="steps">')
        elif name == 'Step':
            heading = f'<p class="step-title">{title}</p>' if title else ''
            self.block(f'<li class="step">{heading}')
        elif name in ('Tabs', 'CodeGroup'):
            self.block('<div class="tabs">')
        elif name == 'Tab':
            self.block(f'<section class="tab" data-title="{title}">'
                       f'<p class="tab-title">{title}</p>')
        elif name == 'CardGroup':
            self.block('<div class="cards">')
        elif name == 'Card':
            href = html.escape(self.url(attrs.get('href', '')), quote=True)
            heading = f'<a href="{href}">{title}</a>' if href else title
            self.block(f'<div class="card"><p class="card-title">{heading}</p>')
        elif name in ('ParamField', 'ResponseField'):
            self.block(self.field(attrs))
        elif name == 'Update':
            self.block('<section class="update">', '')
            when = f" ({attrs['description']})" if attrs.get('description') else ''
            self.block(f"### {attrs.get('label', '')}{when}")
        elif name in ('RequestExample', 'ResponseExample'):
            self.block('<div class="example"><p class="example-title">'
                       f"{'Request' if name == 'RequestExample' else 'Response'}</p>")
        elif name == 'Frame':
            self.frame_images = []
            self.frame_caption = attrs.get('caption')
        self.stack.append([name, None])
        if self_closing:
            self.close(name)

    def offset(self) -> int:
        """How far a component is inside the text around it: under a list item, 2 or 3."""
        if not self.stack:
            return min(self.indent, 3 if self.in_list() else 0)
        return max(0, self.indent - (self.stack[-1][1] or 0)) if self.in_list() else 0

    def field(self, attrs: Dict[str, str]) -> str:
        names = ('path', 'name', 'query', 'body', 'header')
        name = next((attrs[key] for key in names if attrs.get(key)), '')
        details = ''
        if attrs.get('type'):
            details += f' <span class="field-type">{html.escape(attrs["type"])}</span>'
        if attrs.get('required') == 'true':
            details += ' <span class="field-required">required</span>'
        if 'default' in attrs:
            details += (' <span class="field-default">default '
                        f'<code>{html.escape(attrs["default"])}</code></span>')
        return (f'<div class="field"><p class="field-head"><code>{html.escape(name)}</code>'
                f'{details}</p>')

    def close_frame(self) -> None:
        images = [image for image in self.frame_images if ours(image.get('src', ''))]
        light = [i for i in images if 'dark:hidden' in i.get('className', '')]
        dark = [i for i in images if 'dark:block' in i.get('className', '')]
        if light and dark:
            shown = self.image(light[0], 'light') + self.image(dark[0], 'dark')
        else:
            shown = ''.join(self.image(image) for image in images)
        if shown:
            caption = self.frame_caption
            self.block('<figure>' + shown + (
                f'<figcaption>{html.escape(caption)}</figcaption>' if caption else ''
            ) + '</figure>')
        self.frame_images, self.frame_caption = [], None

    def close(self, name: str) -> None:
        ends = {
            'Steps': '</ol>', 'Step': '</li>', 'Tabs': '</div>', 'CodeGroup': '</div>',
            'Tab': '</section>', 'CardGroup': '</div>', 'Card': '</div>', 'Update': '</section>',
            'ParamField': '</div>', 'ResponseField': '</div>', 'Accordion': '</details>',
            'Expandable': '</details>', 'RequestExample': '</div>', 'ResponseExample': '</div>',
            **{callout: '</div>' for callout in CALLOUTS},
        }
        if not any(top == name for top, _ in self.stack):
            return
        while self.stack:
            top, _ = self.stack.pop()
            if top == 'Frame':
                self.close_frame()
            elif top in ends:
                self.block(ends[top])
            self.margin = self.margins.pop() if self.margins else ''
            if top == name:
                break


@dataclass
class Page:
    slug: str                      # /guides/blocks/rust-blocks
    title: str
    sidebar: str
    description: str
    body: str = ''
    toc: List[Tuple[int, str, str]] = field(default_factory=list)  # level, id, text
    anchors: set = field(default_factory=set)
    source: str = ''               # docs/guides/blocks/rust-blocks.mdx
    mermaid: bool = False


def markdown(docs: Path) -> MarkdownIt:
    md = MarkdownIt('commonmark', {'html': True, 'linkify': False})
    md.enable(['table', 'strikethrough'])

    def fence(tokens: List[Token], index: int, options, env) -> str:
        info = tokens[index].info.strip()
        language, _, title = info.partition(' ')
        title = re.sub(r'\b(wrap|lines|theme=\S+|\{[^}]*\})', '', title).strip().strip('"\'')
        if language == 'mermaid':
            env['mermaid'] = True
            return f'<pre class="mermaid">{html.escape(tokens[index].content)}</pre>\n'
        return code_block(tokens[index].content, language, title)

    def table_open(tokens, index, options, env) -> str:
        return '<div class="table" tabindex="0"><table>\n'

    def table_close(tokens, index, options, env) -> str:
        return '</table></div>\n'

    def image(tokens: List[Token], index: int, options, env) -> str:
        token = tokens[index]
        size = None
        source = str(token.attrGet('src') or '')
        if not ours(source):
            return ''
        local = f'{PageConverter.base}docs/'
        if source.startswith(local):
            size = size_of(docs / source[len(local):].split('#')[0])
        width = f' width="{size[0]}" height="{size[1]}"' if size else ''
        return (f'<img src="{html.escape(source, quote=True)}" '
                f'alt="{html.escape(token.content, quote=True)}"{width} loading="lazy" '
                'decoding="async" />')

    md.renderer.rules['fence'] = fence
    md.renderer.rules['image'] = image
    md.renderer.rules['code_block'] = (
        lambda tokens, index, options, env: code_block(tokens[index].content, 'text')
    )
    md.renderer.rules['table_open'] = table_open
    md.renderer.rules['table_close'] = table_close
    return md


def plain(token: Token) -> str:
    return ''.join(
        child.content for child in token.children or [] if child.type in ('text', 'code_inline')
    )


def render(site: Site, slug: str, md: MarkdownIt) -> Page:
    source = site.pages[slug]
    text = source.read_text()
    meta, body = front_matter(text)
    title = title_of(source)
    if not meta.get('title'):
        body = re.sub(r'\A\s*#\s+.+\n', '', body)
    converter = PageConverter(site, source, source)
    tokens = md.parse(converter.convert(body))
    page = Page(
        slug=slug, title=title, sidebar=meta.get('sidebarTitle') or title,
        description=re.sub(r'[`*_]|\[|\]\([^)]*\)', '', meta.get('description', '')),
        source=str(source.relative_to(site.docs.parent)),
    )
    for index, token in enumerate(tokens):
        if token.type != 'heading_open':
            continue
        name = plain(tokens[index + 1]).strip()
        anchor = base = slug_of(name)
        count = 1
        while anchor in page.anchors:
            anchor = f'{base}-{count}'
            count += 1
        page.anchors.add(anchor)
        token.attrSet('id', anchor)
        level = int(token.tag[1])
        if level in (2, 3):
            page.toc.append((level, anchor, name))
        link = Token('html_inline', '', 0)
        link.content = (f' <a class="anchor" data-pagefind-ignore href="#{anchor}" '
                        f'aria-label="Link to {html.escape(name, quote=True)}">#</a>')
        tokens[index + 1].children.append(link)
    env: Dict[str, bool] = {}
    # A corner with no title is a cell: an empty <th> is a header that a reader announces.
    page.body = md.renderer.render(tokens, md.options, env).replace('<th></th>', '<td></td>')
    page.anchors |= set(re.findall(r'\bid="([^"]+)"', page.body))
    page.mermaid = env.get('mermaid', False)
    return page


def nav_pages(pages: List) -> Iterator[str]:
    for page in pages:
        if isinstance(page, str):
            yield '/' + page.lstrip('/')
        elif isinstance(page, dict):
            yield from nav_pages(page.get('pages', []))


def tabs_of(site: Site) -> List[Dict]:
    """The navigation of docs.json: tabs, each with its groups and its pages in order."""
    tabs = []
    for tab in site.config['navigation']['tabs']:
        order = [
            slug for group in tab['groups'] for slug in nav_pages(group.get('pages', []))
            if slug in site.pages
        ]
        tabs.append({'name': tab['tab'], 'groups': tab['groups'], 'pages': order})
    return tabs
