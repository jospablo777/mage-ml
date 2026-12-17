import functools
import os
import secrets
import string
import tempfile
import time

JWT_SECRET_FILE = 'jwt_secret'


def generate_jwt_secret(length=64):
    characters = string.ascii_letters + string.digits
    return ''.join(secrets.choice(characters) for _ in range(length))


def jwt_secret_path() -> str:
    """Where a server without JWT_SECRET keeps the key it signs session cookies with: the
    data folder's secrets folder, beside the key secrets are encrypted with."""
    from mage_ai.settings.repo import get_data_dir

    # get_data_dir() is '~/.mage_data' unexpanded by default.
    return os.path.abspath(
        os.path.join(os.path.expanduser(get_data_dir()), 'secrets', JWT_SECRET_FILE))


def jwt_secret() -> str:
    """The key session cookies are signed with: JWT_SECRET, else a random key made once and
    kept in the data folder (I-1088). Every process of a server reads the same file, the
    gateway gets the key in its environment, and sessions survive restarts. A fixed default
    would be public: anyone could sign a cookie's expiry."""
    return os.getenv('JWT_SECRET') or stored_jwt_secret(jwt_secret_path())


def _stored_jwt_secret(path: str) -> str:
    value = _read(path)
    if value:
        return value
    folder = os.path.dirname(path)
    os.makedirs(folder, exist_ok=True)
    key = generate_jwt_secret()
    # Written whole under another name, then linked into place: two processes starting
    # together both end with the key that was linked first, and none reads half a key.
    descriptor, temporary = tempfile.mkstemp(dir=folder, prefix='.jwt_secret-')
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8') as file:
            file.write(key)
        try:
            os.link(temporary, path)
        except FileExistsError:
            pass
        except OSError:
            # No hard links (an SMB share such as Azure Files, a FAT disk): os.link raised
            # "Operation not permitted" and no one could sign in (L-218).
            _write_exclusively(path, key)
    finally:
        os.unlink(temporary)
    value = _read_written(path)
    if not value:
        raise RuntimeError(
            f'{path} is empty: remove it so MageML makes a new key, or set JWT_SECRET.')
    return value


stored_jwt_secret = functools.lru_cache(maxsize=None)(_stored_jwt_secret)


def _write_exclusively(path: str, key: str) -> None:
    """Creates the key file only if no process has, then writes it: the first to create
    it wins, as with a link. A process that reads it before the key is in waits for it."""
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return
    with os.fdopen(descriptor, 'w', encoding='utf-8') as file:
        file.write(key)


def _read_written(path: str, seconds: float = 2.0) -> str:
    """The key, once in: an empty file is one another process is still writing."""
    deadline = time.monotonic() + seconds
    while True:
        value = _read(path)
        if value or time.monotonic() >= deadline:
            return value
        time.sleep(0.05)


def _read(path: str) -> str:
    try:
        with open(path, encoding='utf-8') as file:
            return file.read().strip()
    except FileNotFoundError:
        return ''
