"""
Rollouts in a service (ROLLOUTS.md, stage 1): with the engine's state file, predict sends
each keyed row by the hash of its key to the challenger or the champion, the same key the
same way every time and the share only adding keys as it grows; the challenger's failures
are served by the champion; unkeyed rows stay on the champion; serve records say what
happened; and the definition checks its rollout settings.
"""
import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd

from mage_ai.pipeline_services import definitions, models
from mage_ai.tests.pipeline_services.test_challengers import (
    Broken,
    Doubler,
    Rounder,
    embed,
)


class Tripler:
    def predict(self, frame):
        return frame['x'].to_numpy() * 3


class RolloutTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        churn = self.root / 'models' / 'churn'
        embed(self.root, churn, Doubler(), '3')
        embed(self.root, churn / 'challengers' / 'v4', Tripler(), '4')
        embed(self.root, churn / 'challengers' / 'broken', Broken(), '5')
        embed(self.root, churn / 'challengers' / 'rounder', Rounder(), '6')
        (churn / models.CHALLENGERS_FILE).write_text(json.dumps(dict(
            sample=1.0, challengers=[dict(name='v4', version='4'),
                                     dict(name='broken', version='5')],
            rollout=dict(challenger='v4', steps=[0.1, 0.5, 1.0], promote='auto'),
        )))
        self.shadow = self.root / 'shadow'
        self.rollouts = self.root / 'rollouts'
        self.rollouts.mkdir()
        environment = patch.dict(os.environ, {
            models.MODELS_DIR_ENV: str(self.root / 'models'),
            models.SHADOW_DIR_ENV: str(self.shadow),
            models.ROLLOUT_DIR_ENV: str(self.rollouts),
            'MAGE_SERVICE': '1',
        })
        environment.start()
        self.addCleanup(environment.stop)
        models._loaded.clear()
        models._rollout_cache.clear()
        self.addCleanup(models._loaded.clear)
        self.frame = pd.DataFrame(dict(id=range(400), x=np.arange(1, 401, dtype=float)))

    def set_state(self, share, challenger='v4', status='canary'):
        path = self.rollouts / 'churn.json'
        path.write_text(json.dumps(dict(challenger=challenger, share=share, status=status,
                                        step=0)))
        # A new modification time for each write, as the engine's renames give.
        stamp = path.stat().st_mtime_ns + len(str(share)) * 1_000_000 + int(share * 1e6)
        os.utime(path, ns=(stamp, stamp))

    def records(self, label, kind=None):
        # The challengers' records are written by a background thread: a read while it
        # appends saw half a line in CI (I-947). The engine's readers skip such a line and
        # read it whole the next time.
        if models._shadow_queue is not None:
            models._shadow_queue.join()
        lines = []
        for path in sorted((self.shadow / 'churn' / label).glob('*.jsonl')):
            lines += [json.loads(line) for line in path.read_text().splitlines()]
        return [r for r in lines if kind is None or r['kind'] == kind]

    def served(self, output):
        return {i for i, (x, y) in enumerate(zip(self.frame['x'], output)) if y == x * 3}

    def test_rows_split_by_key_and_stay_with_their_model(self):
        self.set_state(0.1)
        first = models.predict('churn', self.frame, key='id', flavor='native')
        again = models.predict('churn', self.frame, key='id', flavor='native')
        self.assertTrue(models.wait_for_challengers())

        served = self.served(first)
        self.assertEqual(served, self.served(again))
        self.assertTrue(20 <= len(served) <= 60, len(served))
        for i, value in enumerate(first):
            self.assertEqual(value, self.frame['x'][i] * (3 if i in served else 2))
        self.assertIsInstance(first, np.ndarray)

        self.set_state(0.5)
        wider = self.served(models.predict('churn', self.frame, key='id', flavor='native'))
        self.assertLess(served, wider)
        # The shadow thread writes the third call's row records: read them once written.
        self.assertTrue(models.wait_for_challengers())

        serve = self.records('v4', 'serve')
        self.assertEqual(len(serve), 3)
        self.assertEqual((serve[0]['rows'], serve[0]['challenger_rows'],
                          serve[0]['champion_rows']), (400, len(served), 400 - len(served)))
        self.assertEqual((serve[0]['share'], serve[0]['status'], serve[0]['error']),
                         (0.1, 'canary', None))

    def test_the_champion_answers_where_the_challenger_fails(self):
        self.set_state(0.5, challenger='broken')
        output = models.predict('churn', self.frame, key='id', flavor='native')
        self.assertEqual(output.tolist(), (self.frame['x'] * 2).tolist())
        [serve] = self.records('broken', 'serve')
        self.assertEqual(serve['error'], 'RuntimeError: the challenger is broken')
        self.assertEqual((serve['challenger_rows'], serve['champion_rows']), (0, 400))
        self.assertGreater(serve['fallback_rows'], 100)

    def test_unkeyed_rows_stay_on_the_champion(self):
        self.set_state(1.0)
        output = models.predict('churn', self.frame, flavor='native')
        self.assertEqual(output.tolist(), (self.frame['x'] * 2).tolist())
        [serve] = self.records('v4', 'serve')
        self.assertEqual((serve['unkeyed_rows'], serve['challenger_rows']), (400, 0))

    def test_without_a_share_or_with_another_challenger_nothing_changes(self):
        for share, challenger in ((0, 'v4'), (1.0, 'rounder')):
            with self.subTest(share=share, challenger=challenger):
                self.set_state(share, challenger=challenger)
                output = models.predict('churn', self.frame, key='id', flavor='native')
                self.assertEqual(output.tolist(), (self.frame['x'] * 2).tolist())
        self.assertEqual(self.records('v4', 'serve'), [])

    def test_the_champion_shadows_the_rows_the_challenger_served(self):
        self.set_state(1.0)
        small = self.frame.head(5)
        models.predict('churn', small, key='id', flavor='native')
        self.assertTrue(models.wait_for_challengers())
        rows = [r for r in self.records('v4', 'row') if r.get('served')]
        self.assertEqual([(r['key'], r['champion'], r['challenger']) for r in rows],
                         [(i, 2.0 * (i + 1), 3.0 * (i + 1)) for i in range(5)])

    def test_an_ab_test_records_each_served_key(self):
        settings = self.root / 'models' / 'churn' / models.CHALLENGERS_FILE
        value = json.loads(settings.read_text())
        value['rollout']['promote'] = 'manual'
        settings.write_text(json.dumps(value))
        self.set_state(0.5)
        output = models.predict('churn', self.frame, key='id', flavor='native')
        [serve] = self.records('v4', 'serve')
        self.assertEqual(set(serve['challenger_keys']), self.served(output))

    def test_outputs_merge_in_input_order_for_each_type(self):
        positions, rest = [1, 3], [0, 2]
        cases = (
            (np.array([10, 30]), np.array([0, 20]), [0, 10, 20, 30]),
            (pd.Series([10, 30]), pd.Series([0, 20]), [0, 10, 20, 30]),
            ([10, 30], [0, 20], [0, 10, 20, 30]),
        )
        for theirs, ours, expected in cases:
            merged = models._merge([(rest, ours), (positions, theirs)], 4)
            self.assertEqual(list(merged), expected)
        frame = models._merge([(rest, pd.DataFrame(dict(p=[0.0, 0.2]))),
                               (positions, pd.DataFrame(dict(p=[0.1, 0.3])))], 4)
        self.assertEqual(frame['p'].tolist(), [0.0, 0.1, 0.2, 0.3])
        with self.assertRaisesRegex(ValueError, 'different shapes'):
            models._merge([(rest, np.zeros((2, 2))), (positions, np.zeros(2))], 4)


class RolloutDefinitionTest(unittest.TestCase):
    def model(self, **rollout):
        return dict(name='churn', uri='models:/churn/3',
                    challengers=[dict(name='v4', uri='models:/churn/4')],
                    rollout=dict(challenger='v4', **rollout))

    def test_defaults_and_the_hold_in_seconds(self):
        self.assertIsNone(definitions._rollout_problem(self.model()))
        self.assertEqual(definitions.rollout_settings(self.model(hold='2m')), dict(
            challenger='v4', steps=[0.05, 0.25, 0.5, 1.0], hold_seconds=120.0, min_rows=500,
            gates=dict(max_error_rate=0.01, max_latency_ratio=1.5), promote='auto',
        ))

    def test_wrong_settings_are_named(self):
        for rollout, problem in (
            (dict(challenger='v9'), 'names one of the model\'s challengers (v4)'),
            (dict(steps=[0.5, 0.25]), 'rising shares'),
            (dict(steps=[0, 1]), 'rising shares'),
            (dict(hold='soon'), 'rollout.hold'),
            (dict(min_rows=0), 'min_rows'),
            (dict(gates=dict(max_errors=1)), 'rollout.gates'),
            (dict(promote='later'), 'auto or manual'),
            (dict(every='1m'), 'rollout takes'),
        ):
            with self.subTest(rollout=rollout):
                model = self.model()
                model['rollout'].update(rollout)
                self.assertIn(problem, definitions._rollout_problem(model))


class RolloutClientTest(unittest.TestCase):
    def test_lines_and_actions(self):
        from mage_ai.pipeline_services import client

        sent = []

        class FakeEndpoint:
            def json(self, path, params=None):
                return dict(rollouts=[dict(
                    model='churn', state=dict(challenger='v4', status='canary', share=0.25,
                                              step=1, reason='gates passed'),
                    step=dict(served_rows=40, fallback_rows=1, error_rate=0.0244,
                              agreement=0.95),
                )])

            def get(self, path, params=None, timeout=30, body=None, headers=None):
                sent.append((path, body, headers))
                return json.dumps(dict(state=dict(challenger='v4', status='paused',
                                                  share=0.25, step=1))).encode()

        api = FakeEndpoint()
        self.assertEqual(client.rollout_lines(client.rollouts(api)), [
            'churn -> v4: canary, 25 % of keyed rows, step 2 (gates passed)',
            '  this step: 40 rows served, 1 fell back, error rate 2.44 %, agreement 95.0 %',
        ])
        state = client.rollout_action(api, 'churn', 'pause', 'ana')
        self.assertEqual(state['status'], 'paused')
        self.assertEqual(sent, [('/v1/rollouts/churn/pause', {}, {'X-Mage-Actor': 'ana'})])
        with self.assertRaisesRegex(client.ClientError, 'not a rollout action'):
            client.rollout_action(api, 'churn', 'skip', 'ana')
