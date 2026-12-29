"""
Records what the landing page shows of the example: runs customer_churn in a working copy of
website/example/shop and writes website/data/example.json (each block's time, tests, log,
columns with a chart over every row, first rows) and the chart its R block draws. With
--service, also what the exported service answers over HTTP and how long it takes.

    python website/example/record.py <working copy of the project> [--service http://127.0.0.1:6790]

website/README.md says how to make the working copy.
"""
import argparse
import datetime
import hashlib
import json
import re
import subprocess
import time
import urllib.request
from pathlib import Path

from PIL import Image

WEBSITE = Path(__file__).resolve().parents[1]
SHOP = WEBSITE / 'example' / 'shop'
PIPELINE = 'customer_churn'
TYPES = {
    'int32': 'Int32', 'int64': 'Int64', 'uint32': 'UInt32', 'uint64': 'UInt64',
    'double': 'Float64', 'float': 'Float32', 'large_string': 'String', 'string': 'String',
    'string_view': 'String', 'timestamp[us, tz=UTC]': 'Datetime(µs, UTC)',
}
BARS = 16
REQUEST = {'rows': [
    {'customer_id': 7, 'recency_days': 212, 'frequency': 2, 'monetary_usd': 96.4},
    {'customer_id': 8, 'recency_days': 6, 'frequency': 31, 'monetary_usd': 2210.0},
]}


def sources_of(project: Path) -> str:
    """A digest of the example's files as a copy of the project has them."""
    digest = hashlib.sha256()
    for path in sorted(path for path in SHOP.rglob('*') if path.is_file()):
        name = path.relative_to(SHOP)
        digest.update(f'{name.as_posix()}\n'.encode() + (project / name).read_bytes() + b'\0')
    return digest.hexdigest()


def mage(*args: str) -> str:
    done = subprocess.run(['mage', *args], capture_output=True, text=True)
    if done.returncode:
        raise SystemExit(f'mage {" ".join(args)} failed:\n{done.stdout}\n{done.stderr}')
    return done.stdout


def column(name: str, arrow_type: str, values: list) -> dict:
    """What ColumnAtlas shows over a column, from every row."""
    kind = TYPES.get(arrow_type, arrow_type)
    present = [value for value in values if value is not None]
    entry = {'name': name, 'type': kind, 'missing': len(values) - len(present),
             'distinct': len(set(present))}
    if kind == 'String':
        counts = sorted(((present.count(v), v) for v in set(present)), reverse=True)
        entry['shares'] = [[v, round(n / len(present), 4)] for n, v in counts[:6]]
        return entry
    numbers = present
    if kind.startswith('Datetime'):
        numbers = [
            datetime.datetime.fromisoformat(v.replace('Z', '+00:00')).timestamp() for v in present
        ]
    low, high = min(numbers), max(numbers)
    bars = [0] * BARS
    for number in numbers:
        bars[min(BARS - 1, int((number - low) / ((high - low) or 1) * BARS))] += 1
    entry['bars'] = bars
    if not kind.startswith('Datetime'):
        ordered = sorted(numbers)
        middle = len(ordered) // 2
        median = ordered[middle] if len(ordered) % 2 else sum(ordered[middle - 1:middle + 1]) / 2
        entry.update(min=low, max=high, median=round(median, 4),
                     mean=round(sum(numbers) / len(numbers), 2))
    return entry


def record_run(project: Path) -> dict:
    mage('run', str(project), PIPELINE)  # builds the Rust blocks; the next run is measured
    printed = mage('run', str(project), PIPELINE)
    graph = json.loads(mage('pipelines', 'graph', str(project), PIPELINE, '--json'))
    outputs = {}
    for block in graph['blocks']:
        listed = mage('outputs', 'list', str(project), PIPELINE)
        if f'{block["uuid"]}.output_0' in listed:
            outputs[block['uuid']] = json.loads(mage(
                'outputs', 'show', str(project), PIPELINE, block['uuid'],
                '--rows', '1000000', '--json',
            ))
    blocks = []
    for block in graph['blocks']:
        uuid = block['uuid']
        log = re.search(rf'^\[\d/\d\] {uuid}\n(.*?)^\[\d/\d\] {uuid} done', printed, re.M | re.S)
        times = re.search(rf'^{uuid}\s+([\d.]+)\s+(\S.*)$', printed, re.M)
        entry = {
            'name': uuid, 'language': block['language'], 'type': block['type'],
            'seconds': float(times.group(1)),
            'tests': None if times.group(2) == '-' else times.group(2),
            'log': [x for x in log.group(1).splitlines() if x.strip() and not x.startswith('---')],
        }
        output = outputs.get(uuid)
        if output:
            entry['rows'] = output['rows']
            entry['columns'] = [
                column(c['name'], c['type'], [row[c['name']] for row in output['head']])
                for c in output['columns']
            ]
            entry['head'] = output['head'][:14]
        blocks.append(entry)
    summary = printed[printed.index('Block  '):].splitlines()
    return {
        'pipeline': PIPELINE,
        'mageml': re.search(r'\d+\.\d+\.\d+[\w.]*', mage('--version')).group(0),
        'recorded': datetime.date.today().isoformat(),
        'machine': 'Apple M4 Pro laptop',
        'blocks': blocks,
        'summary': [line for line in summary if not line.startswith('Recorded as')],
    }


def record_service(project: Path, url: str) -> dict:
    token = (project / '.mage' / 'run' / 'churn' / 'token').read_text().strip()
    path = '/v1/pipelines/score_customer/runs?wait=60&output=churn_score'

    def call() -> tuple:
        request = urllib.request.Request(
            url + path, data=json.dumps({'variables': REQUEST}).encode(),
            headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'},
        )
        start = time.perf_counter()
        with urllib.request.urlopen(request) as response:
            answer = json.load(response)
        return time.perf_counter() - start, answer

    first, answer = call()
    if answer['status'] != 'completed':
        raise SystemExit(f'The service answered {answer}')
    times = sorted(call()[0] for _ in range(100))
    return {
        'path': path, 'request': {'variables': REQUEST},
        'response': {'status': answer['status'], 'output': answer['output']},
        'calls': len(times), 'first_ms': round(first * 1000),
        'median_ms': round(times[49] * 1000, 1), 'p95_ms': round(times[94] * 1000, 1),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('project', type=Path)
    parser.add_argument('--service', help='address of a running `mage service run churn`')
    options = parser.parse_args()
    if sources_of(options.project) != sources_of(SHOP):
        parser.error(f'{options.project} is not a copy of {SHOP}: the page would show other code')
    target = WEBSITE / 'data' / 'example.json'
    recorded = json.loads(target.read_text()) if target.exists() else {}
    if options.service:
        recorded['service'] = record_service(options.project, options.service)
    else:
        recorded.update(record_run(options.project), sources=sources_of(SHOP))
        chart = options.project / 'output' / 'churn_report.png'
        with Image.open(chart) as image:
            image.convert('RGB').resize((1400, 800), Image.Resampling.LANCZOS).save(
                WEBSITE / 'images' / 'churn_report.webp', quality=88, method=6,
            )
    target.write_text(json.dumps(recorded, indent=1, ensure_ascii=False) + '\n')
    print(f'Wrote {target}')


if __name__ == '__main__':
    main()
