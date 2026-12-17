import functools
import os
import secrets
import string
import tempfile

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


@functools.lru_cache(maxsize=None)
def stored_jwt_secret(path: str) -> str:
    value = _read(path)
    if value:
        return value
    folder = os.path.dirname(path)
    os.makedirs(folder, exist_ok=True)
    # Written whole under another name, then linked into place: two processes starting
    # together both end with the key that was linked first, and none reads half a key.
    descriptor, temporary = tempfile.mkstemp(dir=folder, prefix='.jwt_secret-')
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8') as file:
            file.write(generate_jwt_secret())
        try:
            os.link(temporary, path)
        except FileExistsError:
            pass
    finally:
        os.unlink(temporary)
    value = _read(path)
    if not value:
        raise RuntimeError(
            f'{path} is empty: remove it so MageML makes a new key, or set JWT_SECRET.')
    return value


def _read(path: str) -> str:
    try:
        with open(path, encoding='utf-8') as file:
            return file.read().strip()
    except FileNotFoundError:
        return ''
