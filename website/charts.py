"""
The numbers of the landing page's charts, read from website/data, with their place on the
axis. website/test_site.py checks each one against the page it comes from.
"""
from pathlib import Path
from typing import Dict, List

import yaml

DATA = Path(__file__).resolve().parent / 'data'
# A dot's width as a share of the axis on a phone: two that are closer cover each other.
DOT = 5.6


def measurements() -> Dict:
    return yaml.safe_load((DATA / 'measurements.yaml').read_text())


def ways() -> Dict:
    """One row per way of running the pipeline, with a point per language."""
    chart = measurements()['ways']
    top = chart['axis'][-1]
    for row in chart['rows']:
        row['points'] = [
            {'language': language, 'seconds': seconds, 'at': round(100 * seconds / top, 2)}
            for language, seconds in row.pop('seconds').items()
        ]
        row['lanes'] = apart(row['points'])
        times = [point['seconds'] for point in row['points']]
        row['low'], row['high'] = min(times), max(times)
        row['from'], row['to'] = 100 * row['low'] / top, 100 * row['high'] / top
    chart['ticks'] = [{'value': tick, 'at': 100 * tick / top} for tick in chart['axis']]
    return chart


def apart(points: List[Dict]) -> int:
    """Gives each dot a lane, 0 on the line, so that equal times are seen as two dots."""
    lanes: Dict[int, float] = {}  # the last dot of each lane
    for point in sorted(points, key=lambda p: p['at']):
        point['lane'] = next(
            lane for lane in (0, -1, 1, -2, 2) if point['at'] - lanes.get(lane, -DOT) >= DOT
        )
        lanes[point['lane']] = point['at']
    return len(lanes)


def staggered() -> List[Dict]:
    """The pandas pipeline with 0 to 5 of its blocks written in Rust."""
    seconds = measurements()['staggered']['seconds']
    return [
        {'rust': rust, 'seconds': value, 'height': round(100 * value / max(seconds), 1),
         'slower': value > seconds[0]}
        for rust, value in enumerate(seconds)
    ]


def projects() -> List[Dict]:
    """The projects of data/projects.yaml, with the length of each bar or its bottles."""
    found = yaml.safe_load((DATA / 'projects.yaml').read_text())
    for project in found:
        chart = project['chart']
        top = max(row['value'] for row in chart['rows'])
        for row in chart['rows']:
            row['share'] = round(100 * row['value'] / top, 1)
            if chart['unit'] == 'bottles':
                row['bottles'] = bottles(row['value'])
        if 'limit' in chart:
            chart['limit']['at'] = round(100 * chart['limit']['value'] / top, 1)
    return found


def bottles(value: float) -> List[int]:
    """How full each bottle is, in percent: 2.5 is two full ones and one at half."""
    whole = int(value)
    rest = round(100 * (value - whole))
    return [100] * whole + ([rest] if rest else [])
