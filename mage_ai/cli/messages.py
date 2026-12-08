"""
Error messages of the CLI's commands, as the Rust front end writes them
(rust/mageml_cli/src/style.rs): what went wrong, then where the command is documented.

    ✖ mage triggers show: No trigger nightly. Did you mean: nightly_sales? ...
      → help: mage help triggers show
      → docs: https://github.com/jospablo777/mage-ml/blob/main/docs-md/cli/...

Red and dim on a terminal; plain text in pipes and with NO_COLOR.
"""
import os
import sys
from typing import Iterable, List

DOCS = 'https://github.com/jospablo777/mage-ml/blob/main/docs-md/cli'


def _color() -> bool:
    return (sys.stderr.isatty() and not os.environ.get('NO_COLOR')
            and os.environ.get('TERM') != 'dumb')


def _paint(text: str, code: str) -> str:
    return f'\x1b[{code}m{text}\x1b[0m' if _color() else text


def docs_url(command: str) -> str:
    from mage_ai.cli import reference

    page = reference.page_of(command)
    if page is None:
        return ''
    return f'{DOCS}/{page}.md#mage-{command.replace(" ", "-")}'


def error(message: str, command: str) -> None:
    lines = [f'{_paint(f"✖ mage {command}:", "1;91")} {message}']
    url = docs_url(command)
    if url:
        lines.append(f'  {_paint("→ help:", "2")} mage help {command}')
        lines.append(f'  {_paint("→ docs:", "2")} {_paint(url, "2;4")}')
    print('\n'.join(lines), file=sys.stderr)


def close_names(wanted: str, names: Iterable[str]) -> List[str]:
    """Names close to a mistyped one, at most five."""
    import difflib

    names = sorted(set(n for n in names if n))
    containing = [n for n in names if wanted.lower() in n.lower()]
    similar = difflib.get_close_matches(wanted, names, n=5, cutoff=0.6)
    return list(dict.fromkeys(containing + similar))[:5]
