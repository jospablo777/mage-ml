"""
Promotion of a pipeline from one project to another (orchestration/promotions.py): proposed
with its diff, approved, rejected and rolled back; refused when the target changed since, and
when a bundle reaches outside the pipeline and its blocks.
"""
import io
import json
import os
import tempfile
import textwrap
import unittest
import zipfile
from pathlib import Path

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.repo_manager import init_repo
from mage_ai.orchestration import promotions
from mage_ai.orchestration.promotions import PromotionError
from mage_ai.tests.base_test import DBTestCase


class PromotionsTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.folder = tempfile.TemporaryDirectory()
        self.source = os.path.join(self.folder.name, 'dev')
        self.target = os.path.join(self.folder.name, 'prod')
        init_repo(self.source)
        init_repo(self.target)
        Path(self.source, 'environments.yaml').write_text(textwrap.dedent('''
            environments:
              prod:
                path: ../prod
        '''))

    def tearDown(self):
        self.folder.cleanup()
        super().tearDown()

    def pipeline(self, repo, code="return {'v': 1}", name='prices'):
        pipeline = Pipeline.get(name, repo_path=repo) if os.path.isdir(
            os.path.join(repo, 'pipelines', name)) else Pipeline.create(name, repo_path=repo)
        block = pipeline.get_block('load_prices') or Block.create(
            'load_prices', 'data_loader', repo, language='python', pipeline=pipeline)
        Path(block.file_path).write_text(f'@data_loader\ndef load(*a, **k):\n    {code}\n')
        return Pipeline.get(name, repo_path=repo)

    def target_code(self):
        return Path(self.target, 'data_loaders', 'load_prices.py').read_text()

    def propose(self, note=''):
        return promotions.propose(self.source, 'prices', 'prod', 'ana', note)

    def test_a_pipeline_is_proposed_with_its_diff_and_applied_once_approved(self):
        self.pipeline(self.source)
        promotion = self.propose('new prices')
        self.assertEqual(promotion['status'], 'pending')
        kinds = {c['path']: c['kind'] for c in promotion['changes']}
        self.assertEqual(kinds['data_loaders/load_prices.py'], 'added')
        self.assertEqual(kinds['pipelines/prices/metadata.yaml'], 'added')
        self.assertFalse(Path(self.target, 'data_loaders', 'load_prices.py').exists())
        self.assertEqual(promotion['manifest']['note'], 'new prices')

        applied = promotions.decide(self.target, promotion['id'], 'approve', 'bo', 'looks fine')
        self.assertEqual(applied['status'], 'applied')
        self.assertIn("{'v': 1}", self.target_code())
        target = Pipeline.get('prices', repo_path=self.target)
        self.assertEqual(list(target.blocks_by_uuid), ['load_prices'])
        with self.assertRaisesRegex(PromotionError, 'applied, not pending'):
            promotions.decide(self.target, promotion['id'], 'reject', 'bo')

    def test_the_diff_shows_what_changes_and_a_rollback_restores_it(self):
        self.pipeline(self.source)
        first = self.propose()
        promotions.decide(self.target, first['id'], 'approve', 'bo')
        self.pipeline(self.source, "return {'v': 2}")
        second = self.propose()
        changed = [c for c in promotions.diffs(self.target, second) if c['kind'] == 'changed']
        self.assertEqual([c['path'] for c in changed], ['data_loaders/load_prices.py'])
        self.assertIn("-    return {'v': 1}", changed[0]['diff'])
        self.assertIn("+    return {'v': 2}", changed[0]['diff'])
        promotions.decide(self.target, second['id'], 'approve', 'bo')
        self.assertIn("{'v': 2}", self.target_code())

        # The older one does not roll back past the newer one.
        with self.assertRaisesRegex(PromotionError, 'roll that one back first'):
            promotions.decide(self.target, first['id'], 'rollback', 'bo')
        promotions.decide(self.target, second['id'], 'rollback', 'bo')
        self.assertIn("{'v': 1}", self.target_code())
        promotions.decide(self.target, first['id'], 'rollback', 'bo')
        self.assertFalse(Path(self.target, 'data_loaders', 'load_prices.py').exists())
        self.assertFalse(Path(self.target, 'pipelines', 'prices', 'metadata.yaml').exists())

    def test_a_target_changed_since_the_proposal_is_not_overwritten(self):
        self.pipeline(self.source)
        promotions.decide(self.target, self.propose()['id'], 'approve', 'bo')
        self.pipeline(self.source, "return {'v': 2}")
        proposed = self.propose()
        # Someone edits the target meanwhile.
        Path(self.target, 'data_loaders', 'load_prices.py').write_text('# hotfix\n')
        with self.assertRaisesRegex(PromotionError, 'changed since this promotion was proposed'):
            promotions.decide(self.target, proposed['id'], 'approve', 'bo')
        self.assertEqual(self.target_code(), '# hotfix\n')
        self.assertEqual(promotions.load(self.target, proposed['id'])['status'], 'pending')

    def test_a_rollback_does_not_undo_edits_made_after(self):
        self.pipeline(self.source)
        applied = promotions.decide(self.target, self.propose()['id'], 'approve', 'bo')
        Path(self.target, 'data_loaders', 'load_prices.py').write_text('# edited after\n')
        with self.assertRaisesRegex(PromotionError, 'edited since'):
            promotions.decide(self.target, applied['id'], 'rollback', 'bo')

    def test_a_rejection_writes_nothing(self):
        self.pipeline(self.source)
        proposed = self.propose()
        rejected = promotions.decide(self.target, proposed['id'], 'reject', 'bo', 'not now')
        self.assertEqual(rejected['status'], 'rejected')
        self.assertEqual(rejected['comments'][0]['comment'], 'not now')
        self.assertFalse(Path(self.target, 'data_loaders', 'load_prices.py').exists())

    def test_a_target_without_approval_applies_at_once(self):
        metadata = Path(self.target, 'metadata.yaml')
        metadata.write_text(metadata.read_text() + '\npromotions:\n  require_approval: false\n')
        self.pipeline(self.source)
        self.assertEqual(self.propose()['status'], 'applied')
        self.assertIn("{'v': 1}", self.target_code())

    def test_other_target_pipelines_using_a_block_are_named(self):
        self.pipeline(self.source)
        promotions.decide(self.target, self.propose()['id'], 'approve', 'bo')
        other = Pipeline.create('reports', repo_path=self.target)
        other.add_block(Block.create('load_prices', 'data_loader', self.target,
                                     language='python'))
        self.pipeline(self.source, "return {'v': 3}")
        self.assertEqual(self.propose()['also_used_by'],
                         {'data_loaders/load_prices.py': ['reports']})

    def test_a_bundle_reaching_outside_the_pipeline_is_refused(self):
        for path in ('../escape.py', '/etc/passwd', 'io_config.yaml', 'pipelines/other/x.yaml',
                     'data_loaders/../../x.py'):
            manifest = dict(pipeline_uuid='prices', files={path: 'x'})
            buffer = io.BytesIO()
            with zipfile.ZipFile(buffer, 'w') as archive:
                archive.writestr('manifest.json', json.dumps(manifest))
                archive.writestr(f'files/{path}', 'x')
            with self.subTest(path=path):
                with self.assertRaisesRegex(PromotionError, 'outside the pipeline'):
                    promotions.receive(self.target, buffer.getvalue())
        with self.assertRaisesRegex(PromotionError, 'not a zip'):
            promotions.receive(self.target, b'not a zip')

    def test_a_bundle_whose_files_do_not_match_its_manifest_is_refused(self):
        self.pipeline(self.source)
        bundle = promotions.build_bundle(Pipeline.get('prices', repo_path=self.source), 'ana')
        source = zipfile.ZipFile(io.BytesIO(bundle))
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, 'w') as archive:
            for name in source.namelist():
                content = source.read(name)
                if name.endswith('load_prices.py'):
                    content = b'import os; os.system("rm -rf /")\n'
                archive.writestr(name, content)
        with self.assertRaisesRegex(PromotionError, 'not the file its manifest lists'):
            promotions.receive(self.target, buffer.getvalue())

    def test_environments_are_checked(self):
        Path(self.source, 'environments.yaml').write_text(
            'environments:\n  both:\n    path: ../prod\n    url: http://x\n')
        with self.assertRaisesRegex(PromotionError, 'one of them'):
            promotions.environments(self.source)
        Path(self.source, 'environments.yaml').write_text(
            "environments:\n  staging:\n    url: http://staging\n"
            "    token: \"{{ env_var('NO_SUCH_TOKEN_VAR') }}\"\n")
        self.assertEqual(promotions.describe_environments(self.source),
                         [dict(name='staging', kind='url', target='http://staging')])
        with self.assertRaisesRegex(PromotionError, 'No environment prod'):
            promotions.propose(self.source, 'prices', 'prod', 'ana')


class PromotionIdTest(unittest.TestCase):
    def test_an_id_too_long_for_a_file_name_is_not_found(self):
        """GET /api/promotions/<5,000 characters> failed os.stat with "File name too long"
        and answered 500 with a traceback (Linux campaign, L-064)."""
        from mage_ai.orchestration import promotions

        with tempfile.TemporaryDirectory() as repo:
            Path(repo, promotions.PROMOTIONS_DIR).mkdir(parents=True)
            with self.assertRaisesRegex(PromotionError, 'No promotion'):
                promotions.load(repo, 'x' * 5000)
