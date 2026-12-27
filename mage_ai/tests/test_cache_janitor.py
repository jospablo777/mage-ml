"""scripts/ci/cache_janitor.py: superseded Actions caches are deleted, the newest kept."""
import importlib.util
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location(
    'cache_janitor', Path(__file__).resolve().parents[2] / 'scripts' / 'ci' / 'cache_janitor.py',
)
janitor = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(janitor)

NOW = datetime(2026, 12, 8, 1, 0, tzinfo=timezone.utc)


def cache(id, key, hours_ago, size_gb=1.0, ref='refs/heads/main'):
    return janitor.Cache(id=id, key=key, ref=ref, size=int(size_gb * 1e9),
                         last_accessed=NOW - timedelta(hours=hours_ago))


# Keys as tonight's repository had them.
CACHES = [
    cache(1, 'v0-rust-rust-Linux-x64-607117e6-3a2f0925', 1, 4.58),
    cache(2, 'v0-rust-rust-Linux-x64-607117e6-0bc4a66c', 30, 3.52),
    cache(3, 'rust-blocks-Linux-1.98.0-6dfc3be89840535e34638f913115244d46c-default', 2, 1.95),
    cache(4, 'rust-blocks-Linux-1.98.0-0123456789abcdef0123456789abcdef0123-default', 50, 1.9),
    cache(5, 'icr-images-a94940dc6dcbf19a', 26, 2.59),
    cache(6, 'icr-images-f4fa77e29fb29ea6', 3, 0.54),
    cache(7, 'r-env-Linux-ubuntu26-r4.6-rv0.20.0-29795c1e38844c0a3aff133b50d1636276cfcbd8', 5, 0.2),
    cache(8, 'rust-blocks-ml-Linux-1.98.0-6dfc3be89840535e34638f913115244d46c-all', 40, 2.0),
]


class CacheJanitorTest(unittest.TestCase):
    def test_families_leave_out_the_hash_parts(self):
        self.assertEqual(janitor.family(CACHES[0]), janitor.family(CACHES[1]))
        self.assertEqual(janitor.family(CACHES[2]), janitor.family(CACHES[3]))
        # Another feature set or the ml group's cache is another family.
        self.assertNotEqual(janitor.family(CACHES[2]), janitor.family(CACHES[7]))
        self.assertNotEqual(janitor.family(CACHES[0]), janitor.family(CACHES[2]))

    def test_a_partial_build_is_of_the_family_it_continues(self):
        # On its own it was the newest of its family, and never deleted.
        partial = cache(9, CACHES[2].key + '-partial-52151017810', 60)
        self.assertEqual(janitor.family(partial), janitor.family(CACHES[2]))
        self.assertIn(partial, janitor.superseded([*CACHES, partial], NOW))

    def test_superseded_entries_go_and_the_newest_of_each_family_stays(self):
        gone = janitor.superseded(CACHES, NOW)
        self.assertEqual(sorted(c.id for c in gone), [2, 4, 5])
        # The ml cache is alone in its family: kept, however old.
        self.assertNotIn(8, [c.id for c in gone])

    def test_an_entry_used_within_a_day_is_kept_even_if_superseded(self):
        recent = [cache(1, 'icr-images-a94940dc6dcbf19a', 2), cache(2, 'icr-images-f4fa77e2', 1)]
        self.assertEqual(janitor.superseded(recent, NOW), [])

    def test_caches_of_other_branches_do_not_replace_mains(self):
        caches = [cache(1, 'icr-images-a94940dc6dcbf19a', 30),
                  cache(2, 'icr-images-f4fa77e29fb29ea6', 1, ref='refs/pull/7/merge')]
        self.assertEqual(janitor.superseded(caches, NOW), [])

    def test_over_the_budget_it_deletes_the_superseded_and_asks_for_the_rest(self):
        deleted = []
        with patch.object(janitor, 'list_caches', return_value=CACHES), \
                patch.object(janitor, '_gh', side_effect=lambda args: deleted.append(args)), \
                patch.object(janitor, 'datetime') as clock:
            clock.now.return_value = NOW
            clock.fromisoformat = datetime.fromisoformat
            code = janitor.main(['--repo', 'o/r', '--budget-gb', '9.5'])
        self.assertEqual(len(deleted), 3)
        self.assertTrue(all(args[:3] == ['api', '-X', 'DELETE'] for args in deleted))
        # Kept: 4.58 + 1.95 + 0.54 + 0.2 + 2.0 = 9.27 GB, under 9.5.
        self.assertEqual(code, 0)
        with patch.object(janitor, 'list_caches', return_value=CACHES), \
                patch.object(janitor, '_gh'), patch.object(janitor, 'datetime') as clock:
            clock.now.return_value = NOW
            self.assertEqual(janitor.main(['--repo', 'o/r', '--budget-gb', '8']), 1)

    def test_over_the_budget_superseded_entries_go_within_their_day(self):
        # Three pushes in a day that changed the Rust sources: two superseded entries of
        # each family were still within their day (2026-12-13, 32.5 GB on a 25 GB budget).
        caches = [
            cache(1, 'v0-rust-rust-Linux-x64-58678323-306784ca', 1, 3.85),
            cache(2, 'v0-rust-rust-Linux-x64-58678323-f69dc788', 5, 3.83),
            cache(3, 'rust-blocks-Linux-1.98.0-e1339634196341f07039742cf834f2664e4a-pg', 2, 4.07),
            cache(4, 'rust-blocks-Linux-1.98.0-0369fbf00b622bd1a5d08c8c5bf2ba41fd57-pg', 6, 3.76),
            cache(5, 'rust-blocks-Linux-1.98.0-659a67cf785f902888f59e9d9f6c530b8c7f-pg', 8, 3.34),
        ]
        deleted = []
        with patch.object(janitor, 'list_caches', return_value=caches), \
                patch.object(janitor, '_gh', side_effect=lambda args: deleted.append(args[-1])), \
                patch.object(janitor, 'datetime') as clock:
            clock.now.return_value = NOW
            code = janitor.main(['--repo', 'o/r', '--budget-gb', '12'])
        # Oldest first until it fits: 5 (3.34) then 4 (3.76) leave 11.75 GB.
        self.assertEqual(deleted, ['repos/o/r/actions/caches/5', 'repos/o/r/actions/caches/4'])
        self.assertEqual(code, 0)
        # The newest entry of a family is never deleted, even over the budget.
        with patch.object(janitor, 'list_caches', return_value=caches), \
                patch.object(janitor, '_gh', side_effect=lambda args: deleted.append(args[-1])), \
                patch.object(janitor, 'datetime') as clock:
            clock.now.return_value = NOW
            deleted.clear()
            self.assertEqual(janitor.main(['--repo', 'o/r', '--budget-gb', '5']), 1)
        self.assertNotIn('repos/o/r/actions/caches/1', deleted)
        self.assertNotIn('repos/o/r/actions/caches/3', deleted)
