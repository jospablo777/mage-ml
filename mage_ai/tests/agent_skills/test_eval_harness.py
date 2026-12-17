"""
scripts/agents/eval: the graders fail on a task's set-up project and pass on its reference,
and a run of an agent in both arms is graded and summarized. The agent here is a stand-in
that applies the reference solution when the skills are installed and does nothing without.
"""
import importlib.util
import json
import shlex
import sys
import tempfile
import unittest
from pathlib import Path

EVAL = Path(__file__).resolve().parents[3] / 'scripts' / 'agents' / 'eval'
sys.path.insert(0, str(EVAL))
SPEC = importlib.util.spec_from_file_location('eval_run', EVAL / 'run.py')
run = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(run)



def stand_in(skills='.agents/skills'):
    return (
        f'{shlex.quote(sys.executable)} -c "import sys, pathlib; '
        f'sys.path.insert(0, {str(EVAL)!r}); import tasks; root = pathlib.Path.cwd(); '
        "prompt = (root / 'TASK.md').read_text().strip(); "
        'task = next(t for t in tasks.TASKS if t.prompt == prompt); '
        f"print('working'); (root / {skills!r}).is_dir() and task.reference(root)\""
    )


STAND_IN = stand_in()


class EvalHarnessTest(unittest.TestCase):
    def test_the_variable_tasks_grader_separates_set_up_from_reference(self):
        task = [t for t in run.TASKS if t.id == 'variable_one_day']
        self.assertEqual(run.validate(task), 0)

    def test_both_arms_are_graded_and_summarized(self):
        task = [t for t in run.TASKS if t.id == 'variable_one_day']
        with tempfile.TemporaryDirectory() as folder:
            out = Path(folder, 'results.jsonl')
            run.run_agent(task, STAND_IN, repeats=1, out=out)
            records = [json.loads(line) for line in out.read_text().splitlines()]
            self.assertEqual({r['arm']: r['passed'] for r in records},
                             {'skills': True, 'none': False}, records)
            result = run.summary(out)
        self.assertEqual(result['success'], {'skills': 1.0, 'none': 0.0})
        self.assertEqual(result['difference'], 1.0)
        self.assertEqual(result['interval_95'], [1.0, 1.0])

    def test_the_skills_arm_installs_where_the_agent_reads_and_logs_each_run(self):
        task = [t for t in run.TASKS if t.id == 'variable_one_day']
        with tempfile.TemporaryDirectory() as folder:
            out, logs = Path(folder, 'results.jsonl'), Path(folder, 'logs')
            run.run_agent(task, stand_in('.claude/skills'), repeats=1, out=out, logs=logs,
                          install_args=['--skills-dir', '.claude/skills',
                                        '--instructions-file', 'CLAUDE.md'])
            records = [json.loads(line) for line in out.read_text().splitlines()]
            self.assertEqual({r['arm']: r['passed'] for r in records},
                             {'skills': True, 'none': False}, records)
            log = (logs / 'variable_one_day-skills-0.log').read_text()
        self.assertIn('working', log)
        self.assertIn('--- grade\npassed', log)

    def test_a_run_that_installs_a_package_is_invalid_and_stops_the_evaluation(self):
        task = [t for t in run.TASKS if t.id == 'variable_one_day']
        with tempfile.TemporaryDirectory() as folder:
            guarded = Path(folder, 'site-packages')
            guarded.mkdir()
            installs = (f'{shlex.quote(sys.executable)} -c "import pathlib; '
                        f"pathlib.Path({str(guarded)!r}, 'mage_ai-0.9.81.dist-info').mkdir()\"")
            out = Path(folder, 'results.jsonl')
            with self.assertRaisesRegex(run.EnvironmentChanged, 'mage_ai-0.9.81.dist-info'):
                run.run_agent(task, installs, repeats=1, out=out, guarded=guarded)
            [record] = [json.loads(line) for line in out.read_text().splitlines()]
            self.assertFalse(record['passed'])
            self.assertTrue(record['problem'].startswith('invalid:'), record)
            self.assertEqual(run.summary(out)['runs'], {'skills': 0, 'none': 0})
