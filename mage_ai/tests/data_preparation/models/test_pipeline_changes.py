"""
Changes to one pipeline at once (I-933): each request changed the pipeline it had loaded and
wrote it whole, so of 40 blocks 8 clients added at once 33 were lost from metadata.yaml (their
files left, every answer a success), and description updates brought deleted blocks back.
"""
import asyncio
import contextvars
import os
import tempfile
import threading
import time
import uuid
from unittest.mock import patch

from mage_ai.data_preparation.models import pipeline_changes
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import AsyncDBTestCase, TestCase


class LockTest(TestCase):
    def setUp(self):
        super().setUp()
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.project = folder.name

    def test_threads_change_one_at_a_time_and_a_change_inside_another_does_not_wait(self):
        inside, overlaps, nested = [], [], []

        def change():
            for _ in range(20):
                with pipeline_changes.changing(self.project) as fresh:
                    self.assertTrue(fresh)
                    inside.append(1)
                    if len(inside) > 1:
                        overlaps.append(1)
                    with pipeline_changes.changing(self.project) as again:
                        nested.append(again)
                    time.sleep(0.001)
                    inside.pop()

        threads = [threading.Thread(target=change) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(overlaps, [])
        self.assertEqual(set(nested), {False})
        self.assertFalse(pipeline_changes.holding(self.project))
        self.assertTrue(os.path.isfile(pipeline_changes.lock_path(self.project)))

    def test_two_coroutines_on_one_thread_are_two_changes(self):
        # A thread-local record took the second coroutine for a change inside the first.
        order = []

        async def change(name):
            async with pipeline_changes.changing_async(self.project) as fresh:
                order.append((name, 'in', fresh))
                await asyncio.sleep(0.05)
                order.append((name, 'out', fresh))

        async def both():
            await asyncio.gather(change('a'), change('b'))

        asyncio.run(both())
        self.assertEqual([step[1] for step in order], ['in', 'out', 'in', 'out'])
        self.assertTrue(all(step[2] for step in order))

    def test_a_cancelled_wait_leaves_no_lock_and_a_sync_change_on_the_loop_fails_readably(self):
        async def scenario():
            async with pipeline_changes.changing_async(self.project):
                # A task made inside a change shares it (its context is copied); another
                # request's task starts from a context of its own.
                waiting = asyncio.create_task(
                    self._enter(self.project), context=contextvars.Context(),
                )
                await asyncio.sleep(0.05)
                waiting.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await waiting
                # On the event loop a synchronous change cannot wait for a coroutine.
                def other_request():
                    with pipeline_changes.changing(self.project):
                        pass

                with patch.object(pipeline_changes, 'EVENT_LOOP_WAIT_SECONDS', 0.1):
                    with self.assertRaises(pipeline_changes.PipelineBusyError):
                        contextvars.Context().run(other_request)
            # Released, and nothing the cancelled wait left holds it.
            async with pipeline_changes.changing_async(self.project) as fresh:
                self.assertTrue(fresh)

        asyncio.run(scenario())

    async def _enter(self, project):
        async with pipeline_changes.changing_async(project):
            pass


class StaleCopiesTest(AsyncDBTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(f'changes {uuid.uuid4().hex[:8]}', repo_path=self.repo_path)
        self.root = Block.create(
            f'root_{uuid.uuid4().hex[:8]}', 'data_loader', self.repo_path,
            language='python', pipeline=self.pipeline,
        )

    def copy(self) -> Pipeline:
        return Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)

    def saved_blocks(self):
        return {b.uuid: b for b in self.copy().blocks_by_uuid.values()}

    def test_blocks_added_through_stale_copies_are_all_kept(self):
        first, second = self.copy(), self.copy()
        a = Block.create(f'a_{uuid.uuid4().hex[:6]}', 'transformer', self.repo_path,
                         language='python', pipeline=first,
                         upstream_block_uuids=[self.root.uuid])
        b = Block.create(f'b_{uuid.uuid4().hex[:6]}', 'transformer', self.repo_path,
                         language='python', pipeline=second,
                         upstream_block_uuids=[self.root.uuid])
        saved = self.saved_blocks()
        self.assertIn(a.uuid, saved)
        self.assertIn(b.uuid, saved)
        self.assertEqual(
            sorted(x.uuid for x in saved[self.root.uuid].downstream_blocks),
            sorted([a.uuid, b.uuid]),
        )

    def test_a_stale_update_keeps_added_blocks_and_does_not_bring_deleted_ones_back(self):
        doomed = Block.create(f'doomed_{uuid.uuid4().hex[:6]}', 'transformer', self.repo_path,
                              language='python', pipeline=self.copy())
        stale = self.copy()
        added = Block.create(f'added_{uuid.uuid4().hex[:6]}', 'transformer', self.repo_path,
                             language='python', pipeline=self.copy())
        deleter = self.copy()
        deleter.delete_block(deleter.get_block(doomed.uuid))

        asyncio.run(stale.update(dict(description='changed')))

        saved = self.saved_blocks()
        self.assertIn(added.uuid, saved)
        self.assertNotIn(doomed.uuid, saved)
        self.assertEqual(self.copy().description, 'changed')

    def test_a_stale_delete_uses_the_saved_links(self):
        stale = self.copy()
        other = self.copy()
        child = Block.create(f'child_{uuid.uuid4().hex[:6]}', 'transformer', self.repo_path,
                             language='python', pipeline=other,
                             upstream_block_uuids=[self.root.uuid])
        # The stale copy does not know the child: deleting root through it must see that root
        # has a block downstream now, as the saved pipeline does.
        from mage_ai.data_preparation.models.block.errors import (
            HasDownstreamDependencies,
        )

        with self.assertRaises(HasDownstreamDependencies):
            stale.delete_block(stale.get_block(self.root.uuid))
        self.assertIn(child.uuid, self.saved_blocks())

    def test_a_copy_nobody_else_saved_keeps_its_block_objects(self):
        # Reloading makes new Block objects; callers hold theirs, so it happens only when
        # another writer saved the pipeline.
        pipeline = self.copy()
        root = pipeline.get_block(self.root.uuid)
        Block.create(f'next_{uuid.uuid4().hex[:6]}', 'transformer', self.repo_path,
                     language='python', pipeline=pipeline,
                     upstream_block_uuids=[self.root.uuid])
        self.assertIs(pipeline.get_block(self.root.uuid), root)

    def test_variables_and_blocks_changed_through_stale_copies_are_all_kept(self):
        stale_for_variable, stale_for_update = self.copy(), self.copy()
        added = Block.create(f'added_{uuid.uuid4().hex[:6]}', 'transformer', self.repo_path,
                             language='python', pipeline=self.copy())
        stale_for_variable.update_global_variable('region', 'emea')
        asyncio.run(stale_for_update.update(dict(description='after the variable')))

        saved = self.copy()
        self.assertIn(added.uuid, saved.blocks_by_uuid)
        self.assertEqual((saved.variables or {}).get('region'), 'emea')
        self.assertEqual(saved.description, 'after the variable')

        self.copy().delete_global_variable('region')
        self.copy().delete_global_variable('region')
        self.assertNotIn('region', self.copy().variables or {})


class BusyAnswerTest(AsyncDBTestCase):
    def test_a_change_that_waits_too_long_answers_409_and_changes_nothing(self):
        from mage_ai.api.operations.base import BaseOperation
        from mage_ai.api.operations.constants import OperationType

        pipeline = Pipeline.create(f'busy {uuid.uuid4().hex[:8]}', repo_path=self.repo_path)
        held, release = threading.Event(), threading.Event()

        def other_process():
            # Another server or a kernel: its own thread and context.
            with pipeline_changes.changing(self.repo_path):
                held.set()
                release.wait(10)

        holder = threading.Thread(target=other_process)
        holder.start()
        self.addCleanup(holder.join)
        self.addCleanup(release.set)
        held.wait(5)
        from mage_ai.orchestration.db.models.oauth import Role
        from mage_ai.tests.factory import create_user

        Role.create_default_roles()
        editor = create_user(roles_new=[Role.get_role('Editor')])
        with patch.object(pipeline_changes, 'WAIT_SECONDS', 0.2), \
                patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True):
            response = asyncio.run(BaseOperation(
                user=editor, action=OperationType.CREATE, resource='blocks',
                parent_resource='pipelines', parent_resource_id=pipeline.uuid,
                payload=dict(block=dict(name='waits', type='transformer', language='python')),
            ).execute())
        self.assertEqual(response['error']['code'], 409, response)
        self.assertIn('try again', response['error']['message'])
        self.assertNotIn('waits', Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
                         .blocks_by_uuid)


class DbtUpstreamTest(AsyncDBTestCase):
    def test_adding_dbt_upstream_blocks_starts_from_the_saved_pipeline(self):
        # It saved the copy its request had loaded, outside the pipelines lock (I-933).
        from types import SimpleNamespace

        from mage_ai.api.resources.PipelineResource import PipelineResource
        from mage_ai.data_preparation.models.constants import BlockLanguage, BlockType

        pipeline = Pipeline.create(f'dbt {uuid.uuid4().hex[:8]}', repo_path=self.repo_path)
        stale = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)
        added = Block.create(f'added_{uuid.uuid4().hex[:6]}', 'transformer', self.repo_path,
                             language='python',
                             pipeline=Pipeline.get(pipeline.uuid, repo_path=self.repo_path))
        dbt_block = SimpleNamespace(type=BlockType.DBT, language=BlockLanguage.SQL,
                                    upstream_dbt_blocks=lambda: [])
        with patch.object(Pipeline, 'get_block', return_value=dbt_block):
            asyncio.run(PipelineResource(stale, None).update(
                dict(add_upstream_for_block_uuid='model')))
        self.assertIn(added.uuid,
                      Pipeline.get(pipeline.uuid, repo_path=self.repo_path).blocks_by_uuid)
