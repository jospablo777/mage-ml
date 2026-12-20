import os
import shutil
import uuid
from typing import List, Optional, Tuple

from cryptography.fernet import Fernet, InvalidToken

from mage_ai.data_preparation.models.project import Project
from mage_ai.orchestration.constants import Entity
from mage_ai.orchestration.db import safe_db_query
from mage_ai.settings.repo import get_data_dir
from mage_ai.shared.environments import is_test

DEFAULT_MAGE_SECRETS_DIR = 'secrets'
if is_test():
    # The data folder is the working directory in a test run, which pytest-xdist's workers
    # share: a test that removed the folder removed the key another worker's secrets were
    # written with (I-496). Each worker keeps its own, as it keeps its own test database.
    DEFAULT_MAGE_SECRETS_DIR += os.getenv('PYTEST_XDIST_WORKER', '')


def get_secrets_dir(
    entity: Entity,
    project_uuid: str = None,
    pipeline_uuid: str = None,
) -> str:
    """
    Returns the path of the directory to store the secret encryption key and key uuid based
    on the entity type.

    Args:
        entity (Entity): Entity for the secret (global, project, pipeline)
        project_uuid (str): Project uuid, required if entity is project or pipeline
        pipeline_uuid (str): Pipeline uuid, required if entity is pipeline

    Returns:
        str: /path/to/secrets/directory
    """
    secrets_dir = os.path.join(get_data_dir(), DEFAULT_MAGE_SECRETS_DIR)
    # Use expanduser path if the secrets dir hasn't been created yet
    if not os.path.exists(secrets_dir):
        secrets_dir = os.path.expanduser(secrets_dir)

    secrets_dir = os.path.abspath(secrets_dir)

    if entity == Entity.GLOBAL:
        return secrets_dir
    elif entity == Entity.PROJECT:
        return os.path.join(secrets_dir, 'projects', project_uuid)
    elif entity == Entity.PIPELINE:
        return os.path.join(
            secrets_dir,
            'projects',
            project_uuid,
            'pipelines',
            pipeline_uuid,
        )

    return secrets_dir


def rename_pipeline_secrets_dir(
    project_uuid: str,
    old_pipeline_uuid: str,
    new_pipeline_uuid: str,
):
    secrets_dir = get_secrets_dir(
        Entity.PIPELINE,
        project_uuid,
        old_pipeline_uuid,
    )
    if os.path.exists(secrets_dir):
        shutil.move(
            secrets_dir,
            get_secrets_dir(
                Entity.PIPELINE,
                project_uuid,
                new_pipeline_uuid,
            )
        )


def delete_secrets_dir(
    entity: Entity,
    project_uuid: str = None,
    pipeline_uuid: str = None,
):
    secrets_dir = get_secrets_dir(entity, project_uuid, pipeline_uuid)
    if os.path.exists(secrets_dir):
        shutil.rmtree(secrets_dir)


@safe_db_query
def create_secret(
    name: str,
    value: str,
    entity: Entity = Entity.GLOBAL,
    project_uuid: str = None,
    pipeline_uuid: str = None,
    repo_name: str = None,
):
    from mage_ai.orchestration.db.models.secrets import Secret
    missing_values = []
    if entity in [Entity.PROJECT, Entity.PIPELINE] and not project_uuid:
        missing_values.append('project_uuid')

    if entity == Entity.PIPELINE and not pipeline_uuid:
        missing_values.append('pipeline_uuid')

    if missing_values:
        raise Exception(
            'Missing values for creating secret: {}.'.format(', '.join(missing_values)))

    secrets_dir = get_secrets_dir(
        entity,
        project_uuid=project_uuid,
        pipeline_uuid=pipeline_uuid,
    )
    key, key_uuid = _create_key_files(secrets_dir)

    fernet = Fernet(key)
    encrypted_value = fernet.encrypt(value.encode('utf-8')).decode('utf-8')
    kwargs = {
        'name': name,
        'value': encrypted_value,
        'key_uuid': key_uuid,
        'repo_name': repo_name or Project().repo_path_for_database_query('secrets')[0],
    }

    secret = Secret(**kwargs)
    secret.save()
    return secret


def get_valid_secrets_for_repo(repo_names: List[str] = None) -> List:
    """
    This method still only returns secrets for the current repo. This will need to be
    updated in the future to return secrets based on the parameters passed in.
    """
    from mage_ai.orchestration.db.models.secrets import Secret
    key, _ = _get_encryption_key(entity=Entity.GLOBAL)
    if not key:
        return []

    fernet = Fernet(key)

    if not repo_names:
        repo_names = Project().repo_path_for_database_query('secrets')

    secrets = Secret.query.filter(Secret.repo_name.in_(repo_names))
    valid_secrets = []
    if secrets.count() > 0:
        for secret in secrets:
            try:
                if secret:
                    fernet.decrypt(secret.value.encode('utf-8')).decode('utf-8')
                    valid_secrets.append(secret)
            except InvalidToken:
                pass

    return valid_secrets


@safe_db_query
def get_secret_value(
    name: str,
    entity: Entity = Entity.GLOBAL,
    pipeline_uuid: str = None,
    project_uuid: str = None,
    repo_name: str = None,
    **kwargs,
) -> Optional[str]:
    from mage_ai.orchestration.db.models.secrets import Secret
    key, key_uuid = _get_encryption_key(
        entity,
        project_uuid=project_uuid,
        pipeline_uuid=pipeline_uuid,
    )
    secret = None
    if key:
        fernet = Fernet(key)
        if key_uuid:
            secret = Secret.get_secret(name, key_uuid)

        if secret:
            try:
                return fernet.decrypt(secret.value.encode('utf-8')).decode('utf-8')
            except InvalidToken:
                pass

        # For backwards compatibility, check if there is a secret with the name and no uuid
        if entity == Entity.GLOBAL:
            if repo_name is None:
                repo_name = Project().repo_path_for_database_query('secrets')[0]
            secret_legacy = Secret.query.filter(
                Secret.name == name,
                Secret.repo_name == repo_name,
                Secret.key_uuid.is_(None),
            ).one_or_none()

            if secret_legacy:
                try:
                    return fernet.decrypt(secret_legacy.value.encode('utf-8')).decode('utf-8')
                except InvalidToken:
                    pass
    if not kwargs.get('suppress_warning', False):
        print(f'WARNING: Could not find secret value for secret {name}.'
              f'{_why_unreadable(name, entity, project_uuid, pipeline_uuid, key, key_uuid)}')


def _why_unreadable(name, entity, project_uuid, pipeline_uuid, key, key_uuid) -> str:
    """
    Why a secret that is stored cannot be read, or ''. Restored without the data folder's
    secrets/ (or with another one), every secret read as missing and the block failed later,
    on a refused login or an empty value (L-294).
    """
    from mage_ai.orchestration.db.models.secrets import Secret

    try:
        stored = Secret.query.filter(Secret.name == name).all()
    except Exception:
        return ''
    if not stored:
        return ''
    folder = get_secrets_dir(entity, project_uuid=project_uuid, pipeline_uuid=pipeline_uuid)
    restore = (' Restore the secrets folder of the data folder from the backup the database '
               'came from, or set the secret again.')
    if not key:
        return (f' It is stored, but the key it was encrypted with is missing: no key file in '
                f'{folder}.{restore}')
    uuids = {secret.key_uuid for secret in stored if secret.key_uuid}
    if uuids and key_uuid not in uuids:
        return (f' It is stored, but encrypted with another key ({", ".join(sorted(uuids))}) '
                f'than the one in {folder} ({key_uuid}).{restore}')
    return f' It is stored, but the key in {folder} does not decrypt it.{restore}'


def get_secret_value_db_safe(name: str, **kwargs) -> Optional[str]:
    """
    Calls get_secret_value only if the db has already been initialized.
    """
    from mage_ai.orchestration.db import db_connection
    if db_connection.session and db_connection.session.is_active:
        return get_secret_value(name, **kwargs)
    else:
        return None


@safe_db_query
def delete_secret(
    name: str,
    entity: Entity = Entity.GLOBAL,
    pipeline_uuid: str = None,
    project_uuid: str = None,
    repo_name: str = None,
    **kwargs,
) -> None:
    from mage_ai.orchestration.db.models.secrets import Secret
    secret = None
    _, key_uuid = _get_encryption_key(
        entity,
        project_uuid=project_uuid,
        pipeline_uuid=pipeline_uuid,
    )
    if key_uuid:
        secret = Secret.get_secret(name, key_uuid)

    if entity == Entity.GLOBAL and not secret:
        secret = Secret.query.filter(
            Secret.name == name,
            # The value, not the expression, is the fallback: `column == None or ...` took
            # the expression's truth and filtered by a bare string.
            Secret.repo_name == (
                repo_name or Project().repo_path_for_database_query('secrets')[0]
            ),
            Secret.key_uuid.is_(None),
        ).one_or_none()

    if secret:
        secret.delete()
    elif not kwargs.get('suppress_warning', False):
        print(f'WARNING: Could not find secret {name}')


def _restrict_permissions(path: str) -> None:
    """
    Drops group and other permissions from a key file created before keys were
    restricted to their owner.
    """
    try:
        mode = os.stat(path).st_mode & 0o777
        if mode & 0o077:
            os.chmod(path, mode & 0o700)
    except OSError:
        pass


def _write_key_file(key_file: str) -> str:
    """
    Writes a new encryption key that only its owner can read. When another process
    creates the file first, its key is returned.
    """
    key = Fernet.generate_key().decode('utf-8')
    try:
        descriptor = os.open(key_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        with open(key_file, 'r', encoding='utf-8') as f:
            return f.read()

    with os.fdopen(descriptor, 'w', encoding='utf-8') as f:
        f.write(key)

    return key


def _create_key_files(secrets_dir: str) -> Tuple[str, str]:
    """
    Creates key files in the secrets_dir directory if they do not exist. Returns the key
    and key_uuid values.

    Args:
        secrets_dir: The directory to create the key files in.

    Returns:
        Tuple[str, str]: A tuple with the key and key_uuid values.
    """
    key_file = os.path.join(secrets_dir, 'key')
    uuid_file = os.path.join(secrets_dir, 'uuid')

    if not os.path.exists(secrets_dir):
        os.makedirs(secrets_dir, mode=0o700)

    if os.path.exists(key_file):
        _restrict_permissions(key_file)
        with open(key_file, 'r', encoding='utf-8') as f:
            key = f.read()
    else:
        key = _write_key_file(key_file)

    if os.path.exists(uuid_file):
        with open(uuid_file, 'r', encoding='utf-8') as f:
            key_uuid = f.read()
    else:
        key_uuid = uuid.uuid4().hex
        with open(uuid_file, 'w', encoding='utf-8') as f:
            f.write(key_uuid)

    return key, key_uuid


def _get_encryption_key(
    entity: Entity,
    project_uuid: str = None,
    pipeline_uuid: str = None,
) -> Tuple[str, str]:
    secrets_dir = get_secrets_dir(
        entity,
        pipeline_uuid=pipeline_uuid,
        project_uuid=project_uuid,
    )
    key_file = os.path.join(secrets_dir, 'key')
    uuid_file = os.path.join(secrets_dir, 'uuid')

    try:
        with open(key_file, 'r', encoding='utf-8') as f:
            key = f.read()
    except Exception:
        key = None

    try:
        with open(uuid_file, 'r', encoding='utf-8') as f:
            key_uuid = f.read()
    except Exception:
        key_uuid = None

    if key is not None:
        key = key.strip()

    return key, key_uuid
