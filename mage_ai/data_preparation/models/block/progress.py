"""
The progress lines of a block's program (mage::progress): a bar in a terminal, and in a log a
line for every 10 % (F-23).
"""
import sys
from typing import Callable, Dict

from mage_ai.shared import stopping

PROGRESS_MARKER = '\x1emage-progress '
_WIDTH = 30
_CLEAR = '\r\033[K'


class ProgressLines:
    """What to print for each line of one program."""

    def __init__(self):
        self._tenths: Dict[str, int] = {}
        self._drawn = False

    def text(self, line: str, relabel: Callable[[str], str] = lambda line: line) -> str:
        if not line.startswith(PROGRESS_MARKER):
            # The line takes the place of an unfinished bar, which the next update redraws.
            clear, self._drawn = _CLEAR if self._drawn else '', False
            return clear + relabel(line)
        try:
            label, done, total = line[len(PROGRESS_MARKER):].rstrip('\r\n').split('\t')
            done, total = int(done), int(total)
        except ValueError:
            return ''
        if sys.stdout.isatty() and stopping.running_count() <= 1:
            return self._bar(label, done, total)
        return self._line(label, done, total)

    def _bar(self, label: str, done: int, total: int) -> str:
        if not total:
            self._drawn = True
            return f'{_CLEAR}{label}: {done:,}'
        filled = _WIDTH * done // total
        bar = '█' * filled + '░' * (_WIDTH - filled)
        finished = done >= total
        self._drawn = not finished
        return (f'{_CLEAR}{label} {bar} {100 * done // total} % ({done:,} of {total:,})'
                + ('\n' if finished else ''))

    def _line(self, label: str, done: int, total: int) -> str:
        if not total:
            # Each time the count reaches a new power of two.
            tenth = done.bit_length()
        else:
            tenth = 10 * done // total
        if tenth <= self._tenths.get(label, -1):
            return ''
        if total and done >= total:
            # The next step with this label starts over.
            self._tenths.pop(label, None)
        else:
            self._tenths[label] = tenth
        if not total:
            return f'{label}: {done:,}\n'
        return f'{label}: {100 * done // total} % ({done:,} of {total:,})\n'

    def end(self) -> str:
        """After the program's last line: ends the line of an unfinished bar."""
        ended, self._drawn = '\n' if self._drawn else '', False
        return ended
