"""
What `mage run` prints about its blocks: a line when each one starts and ends, with its
position, and the table at the end (F-14, F-18, F-22).
"""
import os
import sys
import threading
from typing import Dict, List, Optional


def _tests_text(tests: Optional[Dict]) -> str:
    tests = tests or {}
    if tests.get('ran'):
        return f'{tests["passed"]}/{tests["ran"]} tests passed'
    if tests.get('defined'):
        return f'{tests["defined"]} tests not run'
    return ''


def _seconds(value: float) -> str:
    return f'{value:.2f} s' if value < 1 else f'{value:.1f} s'


class Progress:
    """The lines of a run with `total` blocks. Stages run in threads: a line is written
    whole."""

    def __init__(self, total: int):
        self.total = total
        # Blocks that started or were skipped.
        self.started = 0
        self._positions: Dict[str, int] = {}
        self._lock = threading.Lock()

    def _say(self, uuid: str, text: str = '', color: str = '1') -> None:
        with self._lock:
            position = self._positions.get(uuid)
            if position is None:
                self.started += 1
                position = self._positions[uuid] = self.started
        width = len(str(self.total))
        head = f'[{position:>{width}}/{self.total}] {uuid}'
        if sys.stdout.isatty() and not os.environ.get('NO_COLOR'):
            head = f'\033[{color}m{head}\033[0m'
        print(f'{head} {text}'.rstrip())

    def start(self, uuid: str) -> None:
        self._say(uuid)

    def done(self, uuid: str, row: Dict) -> None:
        if row.get('planned'):
            self._say(uuid, 'joins the compiled chain, which a later block runs', '2')
            return
        tests = _tests_text(row.get('tests'))
        self._say(uuid, f'done in {_seconds(row.get("seconds") or 0)}'
                  + (f', {tests}' if tests else ''), '32')

    def failed(self, uuid: str, seconds: float) -> None:
        self._say(uuid, f'failed after {_seconds(seconds)}', '31')

    def skipped(self, uuid: str) -> None:
        self._say(uuid, 'skipped', '2')


def _chain_rows(rows: List[Dict], last: Dict) -> List[str]:
    """The blocks of the compiled chain that `last` ran, by the names in its report."""
    names = {row['block'] for row in rows}
    chain = [block.get('block_uuid') for block in last.get('chain') or []]
    return chain if len(chain) > 1 and all(name in names for name in chain) else []


def _status_text(row: Dict) -> str:
    """The Tests column of a block."""
    tests = row.get('tests') or {}
    if row.get('status') == 'condition_failed':
        return 'skipped'
    if row.get('status') == 'upstream_failed':
        return 'not run: upstream failed'
    if tests.get('ran'):
        text = f'{tests["passed"]}/{tests["ran"]} passed'
    elif tests.get('defined'):
        text = f'{tests["defined"]} not run'
    else:
        text = '-'
    if row.get('failed'):
        text = 'failed' if text == '-' else f'{text} (failed)'
    return text


def share_chain_retries(rows: List[Dict]) -> None:
    """Gives each block of a compiled chain the retries that its own failures caused."""
    by_name = {row['block']: row for row in rows}
    for last in rows:
        for name, retries in (last.get('chain_retries') or {}).items():
            if name in by_name:
                by_name[name]['retries'] = retries


def retry_lines(rows: List[Dict]) -> List[str]:
    """
    A line for each block that needed more than one attempt. A block's seconds are those of
    its last attempt, so a run that waited 200 s for an API looked like one that waited
    none (F-50).
    """
    from mage_ai.data_preparation.shared.retry import retries_text

    return [retries_text(row['block'], row['retries']) for row in rows if row.get('retries')]


def _with_chain_tests(rows: List[Dict]) -> None:
    """Gives each block of a compiled chain the tests it ran inside the program."""
    by_name = {row['block']: row for row in rows}
    for last in rows:
        for name in _chain_rows(rows, last)[:-1]:
            results = [t for t in last.get('chain_tests') or []
                       if str(t.get('name', '')).startswith(f'{name}: ')]
            if results:
                by_name[name]['tests'] = dict(
                    defined=len(results), ran=len(results),
                    passed=sum(1 for t in results if t.get('passed')),
                )


def print_run_summary(rows: List[Dict], run_tests: bool, blocks: Optional[int] = None) -> None:
    """
    Each block's time and tests, then the totals: tests are off by default in mage run, so a
    pipeline full of @test functions passed without running one, silently. The blocks of a
    compiled chain are one group with one time, and each block shows what its function took:
    the whole chain was charged to its last block (F-22). `blocks` counts the pipeline's.
    """
    if not rows:
        return
    _with_chain_tests(rows)
    by_name = {row['block']: row for row in rows}
    width = max(len(r['block']) for r in rows) + 2
    lines = [f'{"Block":<{width}}  {"Seconds":>8}  Tests']

    def line(name: str, seconds: Optional[float], text: str) -> str:
        shown = '' if seconds is None else f'{seconds:.2f}'
        return f'{name:<{width}}  {shown:>8}  {text}'

    chains = {}
    for last in rows:
        chain = _chain_rows(rows, last)
        for name in chain:
            chains[name] = (last, chain)
    printed = set()
    for row in rows:
        if row['block'] in printed:
            continue
        last, chain = chains.get(row['block'], (row, []))
        if not chain:
            lines.append(line(row['block'], row.get('seconds'), _status_text(row)))
            continue
        lines.append(line(f'chain of {len(chain)} blocks', last.get('seconds'), ''))
        took = {b['block_uuid']: b for b in last['chain']}
        for name in chain:
            printed.add(name)
            text = _status_text(by_name[name])
            if took[name].get('planned'):
                # Its function returned a query: a later block of the chain computed it.
                text = 'query only' if text == '-' else f'{text}, query only'
            lines.append(line(f'  {name}', took[name].get('seconds'), text))

    ran = sum((r.get('tests') or {}).get('ran', 0) for r in rows)
    passed = sum((r.get('tests') or {}).get('passed', 0) for r in rows)
    defined = sum((r.get('tests') or {}).get('defined', 0) for r in rows)
    failed = sum(1 for r in rows if r.get('failed'))
    total = max(blocks or 0, len(rows))
    outcome = 'all passed' if passed == ran else f'{ran - passed} failed'
    if failed:
        # "6 tests in 10 blocks, all passed." was the last line of a run that failed (F-14).
        text = f'{failed} of {total} blocks failed'
        if ran:
            text += f'; {"the" if passed == ran else "of the"} {ran} tests that ran' \
                    + (' passed' if passed == ran else f', {ran - passed} failed')
        lines.append(f'{text}.')
    elif ran:
        lines.append(f'{ran} tests in {len(rows)} blocks, {outcome}.')
    lines += retry_lines(rows)
    if defined > ran and not run_tests:
        lines.append(f'{defined - ran} block tests were not run: run with --test to run them.')
    print('\n'.join(lines))
