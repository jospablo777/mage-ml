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

STAND_IN = (
    f'{shlex.quote(sys.executable)} -c "import sys, pathlib; sys.path.insert(0, {str(EVAL)!r}); '
    'import tasks; root = pathlib.Path.cwd(); '
    "task = next(t for t in tasks.TASKS if t.prompt == (root / 'TASK.md').read_text().strip()); "
    "(root / '.agents' / 'skills').is_dir() and task.reference(root)\""
)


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
