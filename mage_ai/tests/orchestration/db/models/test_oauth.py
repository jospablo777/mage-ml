import uuid

from mage_ai.orchestration.constants import Entity
from mage_ai.orchestration.db.models.oauth import Permission, Role
from mage_ai.tests.base_test import DBTestCase


class RoleTests(DBTestCase):
    def test_create_default_roles(self):
        Role.create_default_roles()

        owner = Role.query.filter(Role.name == 'Owner').one_or_none()
        self.assertIsNotNone(owner)

    def test_create_default_roles_project(self):
        test_entity_id = uuid.uuid4().hex
        Role.create_default_roles(
            entity=Entity.PROJECT,
            entity_id=test_entity_id,
            name_func=lambda x: f'test_{x}',
        )
        owner = Role.query.filter(Role.name == 'test_Owner').one_or_none()

        self.assertEqual(owner.get_access(entity=Entity.PROJECT, entity_id=test_entity_id), 1)

    def test_create_default_roles_multiple_projects(self):
        test_entity_id = uuid.uuid4().hex
        test_entity_id2 = uuid.uuid4().hex
        Role.create_default_roles(
            entity=Entity.PROJECT,
            entity_id=test_entity_id,
            name_func=lambda x: f'test-2_{x}',
        )
        Role.create_default_roles(
            entity=Entity.PROJECT,
            entity_id=test_entity_id2,
            name_func=lambda x: f'test-2_{x}',
        )
        owner = Role.query.filter(Role.name == 'test-2_Owner').one_or_none()

        self.assertEqual(owner.get_access(entity=Entity.PROJECT, entity_id=test_entity_id), 1)
        self.assertEqual(owner.get_access(entity=Entity.PROJECT, entity_id=test_entity_id2), 1)

    def test_default_roles_next_to_a_custom_permission_get_their_own(self):
        # A custom permission on the entity once kept the defaults from being made, and a
        # new role was saved with None for its permission: startup failed with a FlushError.
        entity_id = uuid.uuid4().hex
        Permission.create(entity=Entity.PROJECT, entity_id=entity_id, access=20496)

        Role.create_default_roles(
            entity=Entity.PROJECT,
            entity_id=entity_id,
            name_func=lambda x: f'custom-{entity_id[:6]}_{x}',
        )

        for name, access in (('Owner', 1), ('Admin', 2), ('Editor', 4), ('Viewer', 8)):
            role = Role.query.filter(Role.name == f'custom-{entity_id[:6]}_{name}').one()
            self.assertEqual([p.access for p in role.permissions], [access])
        accesses = sorted(p.access for p in Permission.query.filter(
            Permission.entity == Entity.PROJECT, Permission.entity_id == entity_id))
        self.assertEqual(accesses, [1, 2, 4, 8, 20496])


class UserAccessTests(DBTestCase):
    def test_a_role_keeps_its_own_permissions_when_others_are_linked_to_it(self):
        from mage_ai.orchestration.db.models.oauth import (
            Permission,
            RolePermission,
            User,
            UserRole,
        )

        project = f'project_{uuid.uuid4().hex}'
        user = User.create(email=f'{uuid.uuid4().hex}@example.com', username=uuid.uuid4().hex)
        role = Role.create(name=f'editors_{uuid.uuid4().hex}')
        UserRole.create(user_id=user.id, role_id=role.id)
        # The role's own permission, as default roles are made: editor on the project.
        Permission.create(entity=Entity.PROJECT, entity_id=project, access=4, role_id=role.id)
        self.assertEqual(user.get_access(Entity.PROJECT, project), 4)

        # A permission linked to the role, as the roles page adds one: viewer of a pipeline.
        linked = Permission.create(entity=Entity.PIPELINE, entity_id='orders', access=8)
        RolePermission.create(role_id=role.id, permission_id=linked.id)

        # Both count: the linked list replaced the role's own, and the editor lost the project.
        self.assertEqual(user.get_access(Entity.PROJECT, project), 4)
        self.assertEqual(user.get_access(Entity.PIPELINE, 'orders'), 8)

        # The user's permissions list shows both too.
        listed = sorted((p.entity_id, p.access) for p in user.permissions())
        self.assertEqual(listed, [('orders', 8), (project, 4)])


class PolicyEntityTests(DBTestCase):
    def test_each_resource_of_a_response_is_checked_for_its_own_entity(self):
        from types import SimpleNamespace

        from mage_ai.api.policies.PipelinePolicy import PipelinePolicy
        from mage_ai.api.resources.PipelineResource import PipelineResource
        from mage_ai.api.result_set import ResultSet
        from mage_ai.data_preparation.repo_manager import get_project_uuid
        from mage_ai.orchestration.db.models.oauth import Permission, User, UserRole

        user = User.create(email=f'{uuid.uuid4().hex}@example.com', username=uuid.uuid4().hex)
        role = Role.create(name=f'viewers_{uuid.uuid4().hex}')
        UserRole.create(user_id=user.id, role_id=role.id)
        Permission.create(
            entity=Entity.PROJECT, entity_id=get_project_uuid(), access=8, role_id=role.id,
        )
        # Nothing on this pipeline, which the project's permission would otherwise give.
        Permission.create(entity=Entity.PIPELINE, entity_id='denied', access=0, role_id=role.id)

        resources = [
            PipelineResource(SimpleNamespace(uuid=name), user) for name in ('allowed', 'denied')
        ]
        ResultSet(resources)
        allowed, denied = (PipelinePolicy(r, user) for r in resources)

        self.assertTrue(allowed.has_at_least_viewer_role())
        # The first pipeline's answer was kept for the whole response, under the check's name.
        self.assertFalse(denied.has_at_least_viewer_role())

    def test_an_operation_reads_a_users_roles_once_for_all_its_resources(self):
        from types import SimpleNamespace
        from unittest.mock import patch

        from mage_ai.api.policies.PipelinePolicy import PipelinePolicy
        from mage_ai.api.resources.PipelineResource import PipelineResource
        from mage_ai.api.result_set import ResultSet
        from mage_ai.data_preparation.repo_manager import get_project_uuid
        from mage_ai.orchestration.db import db_connection
        from mage_ai.orchestration.db.models.oauth import Permission, User, UserRole

        user = User.create(email=f'{uuid.uuid4().hex}@example.com', username=uuid.uuid4().hex)
        role = Role.create(name=f'viewers_{uuid.uuid4().hex}')
        UserRole.create(user_id=user.id, role_id=role.id)
        Permission.create(
            entity=Entity.PROJECT, entity_id=get_project_uuid(), access=8, role_id=role.id,
        )
        Permission.create(entity=Entity.PIPELINE, entity_id='p_3', access=0, role_id=role.id)
        names = [f'p_{i}' for i in range(20)]
        resources = [PipelineResource(SimpleNamespace(uuid=n), user) for n in names]
        ResultSet(resources)

        # An API operation: each pipeline's check walks owner, admin, editor and viewer,
        # and each step read the user's roles again (I-602).
        db_connection.start_cache()
        try:
            with patch.object(User, 'fetch_roles', wraps=User.fetch_roles) as fetch:
                seen = [PipelinePolicy(r, user).has_at_least_viewer_role() for r in resources]
        finally:
            db_connection.stop_cache()
        self.assertEqual(fetch.call_count, 1)
        self.assertEqual([n for n, ok in zip(names, seen) if not ok], ['p_3'])

        # Outside an operation every ask reads the database, so a change shows at once.
        with patch.object(User, 'fetch_roles', wraps=User.fetch_roles) as fetch:
            self.assertEqual(user.get_access(Entity.PIPELINE, 'p_3'), 0)
            self.assertEqual(user.get_access(Entity.PIPELINE, 'p_3'), 0)
        self.assertEqual(fetch.call_count, 2)


class UserSaveTests(DBTestCase):
    def test_a_user_made_with_a_role_is_saved_without_a_flush_warning(self):
        # save() read each column by its name, and User's `owner` column read the `owner`
        # property: its role queries flushed the user before it was in the session, which
        # warned at every first start.
        import warnings
        from unittest.mock import patch

        from sqlalchemy.exc import SAWarning

        from mage_ai.orchestration.db.models.oauth import User

        Role.create_default_roles()
        owner = Role.get_role(Role.DefaultRole.OWNER)
        with warnings.catch_warnings():
            warnings.simplefilter('error', SAWarning)
            with patch.object(User, 'owner', property(lambda _: self.fail('owner was read'))):
                user = User.create(
                    email=f'{uuid.uuid4().hex}@example.com',
                    roles_new=[owner],
                    username=uuid.uuid4().hex,
                )
        self.assertEqual([r.name for r in user.roles_new], [owner.name])
        self.assertTrue(user.owner)
