"""
scripts/ci/action_runtimes.py: the runtime of each GitHub Action the workflows use, and
of those composite actions call, so an action on a deprecated Node fails the Dependency
audit instead of warning in every job. The GitHub API is replaced by a fake.
"""
import importlib.util
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    'action_runtimes', ROOT / 'scripts' / 'ci' / 'action_runtimes.py',
)
ar = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ar)

ACTIONS = {
    ('actions/cache', 'restore', 'v4'): "runs:\n  using: 'node20'\n",
    ('actions/cache', 'restore', 'v5'): "runs:\n  using: 'node24'\n",
    ('acme/wrapper', '', 'v1'): (
        'runs:\n  using: composite\n  steps:\n'
        '    - uses: actions/upload-artifact@v4\n'
        '    - uses: ./local-step\n'
    ),
    ('actions/upload-artifact', '', 'v4'): 'runs:\n  using: node20\n',
    ('hadolint/hadolint-action', '', 'v3'): "runs:\n  using: 'docker'\n",
}


def fetch(repository, path, ref):
    return ACTIONS.get((repository, path, ref))


class ActionRuntimesTest(unittest.TestCase):
    def test_uses_lines_are_read_with_their_path_and_ref(self):
        text = (
            'steps:\n'
            '  - uses: actions/cache/restore@v5\n'
            '    uses: "actions/checkout@3d3c42e5"  # v5\n'
            '  - uses: ./.github/actions/local\n'
            '  - uses: docker://alpine:3\n'
        )
        self.assertEqual(ar.parse_uses(text), [
            ('actions/cache', 'restore', 'v5'),
            ('actions/checkout', '', '3d3c42e5'),
        ])

    def test_a_node20_action_inside_a_composite_one_is_found(self):
        found = ar.runtimes([('acme/wrapper', '', 'v1'), ('actions/cache', 'restore', 'v5'),
                             ('hadolint/hadolint-action', '', 'v3')], fetch)
        self.assertEqual(found[('actions/upload-artifact', '', 'v4')], 'node20')
        self.assertEqual(found[('actions/cache', 'restore', 'v5')], 'node24')
        self.assertEqual(found[('hadolint/hadolint-action', '', 'v3')], 'docker')
        self.assertIn('node20', ar.DEPRECATED)

    def test_an_action_that_cannot_be_read_is_unknown(self):
        self.assertEqual(ar.runtimes([('gone/action', '', 'v1')], fetch),
                         {('gone/action', '', 'v1'): 'unknown'})

    def test_every_workflow_file_is_read(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'workflows').mkdir()
            (root / 'workflows' / 'a.yml').write_text('- uses: actions/cache/restore@v4\n')
            (root / 'actions' / 'x').mkdir(parents=True)
            (root / 'actions' / 'x' / 'action.yaml').write_text('- uses: acme/wrapper@v1\n')
            used = ar.workflow_actions(root)
        self.assertEqual(set(used), {('actions/cache', 'restore', 'v4'),
                                     ('acme/wrapper', '', 'v1')})


if __name__ == '__main__':
    unittest.main()
