"""
Shadow and serve records from several Python workers go to the same file
(`<data>/shadow/<model>/<challenger>/<day>.jsonl`), which the engine reads for a
rollout's gates. Each append must land whole: a buffered file flushed a large call's
records in 8 KB pieces that another worker's lines could split.
"""
import json
import multiprocessing
import tempfile
import unittest
from pathlib import Path

from mage_ai.pipeline_services.models import append_whole

WORKERS = 4
APPENDS = 40
# Larger than a buffered file's 8 KB, as the row records of a large call are.
PAYLOAD = 'x' * 20_000


def _append(path: str, worker: int) -> None:
    for number in range(APPENDS):
        records = [dict(worker=worker, number=number, part=part, pad=PAYLOAD)
                   for part in range(3)]
        lines = ''.join(json.dumps(r) + '\n' for r in records)
        append_whole(Path(path), lines.encode())


class RecordAppendsTest(unittest.TestCase):
    def test_appends_from_several_processes_stay_whole(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'records.jsonl'
            context = multiprocessing.get_context('spawn')
            processes = [context.Process(target=_append, args=(str(path), w))
                         for w in range(WORKERS)]
            for process in processes:
                process.start()
            for process in processes:
                process.join(60)
                self.assertEqual(process.exitcode, 0)
            lines = path.read_text().splitlines()
            records = [json.loads(line) for line in lines]
            self.assertEqual(len(records), WORKERS * APPENDS * 3)
            # Each call's three records stay together and in order.
            for start in range(0, len(records), 3):
                call = records[start:start + 3]
                self.assertEqual({(r['worker'], r['number']) for r in call}, {
                    (call[0]['worker'], call[0]['number'])})
                self.assertEqual([r['part'] for r in call], [0, 1, 2])
