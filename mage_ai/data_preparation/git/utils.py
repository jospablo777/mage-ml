import asyncio
import base64
import os
import re
import shutil
import subprocess
from typing import Callable, List
from urllib.parse import urlparse, urlsplit, urlunsplit

from mage_ai.authentication.oauth.constants import ProviderName, get_ghe_hostname
from mage_ai.authentication.oauth.utils import access_tokens_for_client
from mage_ai.data_preparation.git.constants import (
    DEFAULT_KNOWN_HOSTS_FILE,
    DEFAULT_SSH_KEY_DIRECTORY,
)
from mage_ai.data_preparation.repo_manager import get_project_uuid
from mage_ai.data_preparation.shared.secrets import get_secret_value
from mage_ai.data_preparation.sync import AuthType, GitConfig
from mage_ai.orchestration.db.models.oauth import Oauth2AccessToken, User
from mage_ai.settings import get_bool_value, get_settings_value
from mage_ai.settings.keys import (
    BITBUCKET_HOST,
    GIT_ACCESS_TOKEN,
    GIT_OVERWRITE_WITH_PROJECT_SETTINGS,
    GIT_SSH_PRIVATE_KEY,
    GIT_SSH_PUBLIC_KEY,
    GITLAB_HOST,
)

# Strict RFC-952/1123 hostname (with optional :port). Refuses shell metacharacters.
_SAFE_HOSTNAME_RE = re.compile(
    r'^[A-Za-z0-9](?:[A-Za-z0-9\-]*[A-Za-z0-9])?'
    r'(?:\.[A-Za-z0-9](?:[A-Za-z0-9\-]*[A-Za-z0-9])?)*'
    r'(?::[0-9]{1,5})?$'
)


def _validate_hostname(hostname: str) -> str:
    if not hostname or not _SAFE_HOSTNAME_RE.match(hostname):
        raise ValueError(f'Refusing unsafe SSH hostname: {hostname!r}')
    return hostname


def get_auth_type_from_url(remote_url: str) -> AuthType:
    if 'http://' in remote_url or 'https://' in remote_url:
        return AuthType.HTTPS
    elif 'ssh://' in remote_url:
        return AuthType.SSH
    else:
        return AuthType.OAUTH


def get_provider_from_remote_url(remote_url: str) -> str:
    ghe_hostname = get_ghe_hostname()

    if not remote_url:
        return ProviderName.GITHUB

    bitbucket_host = get_settings_value(BITBUCKET_HOST)
    gitlab_host = get_settings_value(GITLAB_HOST)
    if bitbucket_host and bitbucket_host in remote_url or 'bitbucket.org' in remote_url:
        return ProviderName.BITBUCKET
    elif gitlab_host and gitlab_host in remote_url or 'gitlab.com' in remote_url:
        return ProviderName.GITLAB
    elif 'dev.azure.com' in remote_url:
        return ProviderName.AZURE_DEVOPS
    elif ghe_hostname and ghe_hostname in remote_url:
        return ProviderName.GHE
    else:
        return ProviderName.GITHUB


def create_ssh_keys(
    git_config: GitConfig, repo_path: str, overwrite: bool = False
) -> str:
    if not os.path.exists(DEFAULT_SSH_KEY_DIRECTORY):
        os.mkdir(DEFAULT_SSH_KEY_DIRECTORY, 0o700)
    pubk_secret_name = git_config.ssh_public_key_secret_name
    overwrite_with_project_settings = get_bool_value(
        get_settings_value(GIT_OVERWRITE_WITH_PROJECT_SETTINGS)
    )
    if pubk_secret_name:
        public_key_file = os.path.join(
            DEFAULT_SSH_KEY_DIRECTORY, f'id_rsa_{pubk_secret_name}.pub'
        )
        if not os.path.exists(public_key_file) or overwrite:
            try:
                public_key = get_settings_value(GIT_SSH_PUBLIC_KEY)
                public_key_from_secrets = get_secret_value(
                    pubk_secret_name,
                    repo_name=repo_path,
                    suppress_warning=True,
                )
                if public_key_from_secrets and (
                    not public_key or overwrite_with_project_settings
                ):
                    public_key = public_key_from_secrets
                if public_key:
                    with open(public_key_file, 'w', encoding='utf-8') as f:
                        f.write(base64.b64decode(public_key).decode('utf-8'))
                    os.chmod(public_key_file, 0o600)
            except Exception:
                pass
    pk_secret_name = git_config.ssh_private_key_secret_name
    private_key_file = os.path.join(DEFAULT_SSH_KEY_DIRECTORY, 'id_rsa')
    if pk_secret_name:
        custom_private_key_file = os.path.join(
            DEFAULT_SSH_KEY_DIRECTORY, f'id_rsa_{pk_secret_name}'
        )
        if not os.path.exists(custom_private_key_file) or overwrite:
            try:
                private_key = get_settings_value(GIT_SSH_PRIVATE_KEY)
                private_key_from_secrets = get_secret_value(
                    pk_secret_name,
                    repo_name=repo_path,
                    suppress_warning=True,
                )
                if private_key_from_secrets and (
                    not private_key or overwrite_with_project_settings
                ):
                    private_key = private_key_from_secrets
                if private_key:
                    with open(custom_private_key_file, 'w', encoding='utf-8') as f:
                        f.write(base64.b64decode(private_key).decode('utf-8'))
                    os.chmod(custom_private_key_file, 0o600)
                    private_key_file = custom_private_key_file
            except Exception:
                pass
        else:
            private_key_file = custom_private_key_file
            # ssh refuses a private key that others can read. A key file that already
            # existed, such as one mounted with a group's permissions, was used as it was.
            try:
                os.chmod(private_key_file, 0o600)
            except OSError:
                pass

    url = git_config.remote_repo_link
    if url:
        if not url.startswith('ssh://'):
            url = f'ssh://{url}'
        hostname = urlparse(url).hostname

        # Codecommit requires additional configuration for SSH connection. MageML's own git
        # commands get the user from ssh_command; ~/.ssh/config is written only when there
        # is none (a new container): it was overwritten whole at every setup, the user's
        # own SSH settings with it (I-924).
        config_file = os.path.join(DEFAULT_SSH_KEY_DIRECTORY, 'config')
        if hostname and hostname.startswith('git-codecommit'):
            # Defense in depth: reject hostnames containing shell/newline
            # metacharacters before interpolating them into the SSH config file.
            _validate_hostname(hostname)
            if not os.path.exists(config_file):
                config = f'''Host {hostname}
User {git_config.username}
IdentityFile {private_key_file}
                '''
                with open(
                    os.path.join(DEFAULT_SSH_KEY_DIRECTORY, 'config'), 'w', encoding='utf-8'
                ) as f:
                    f.write(config)

    return private_key_file


def ssh_command(git_config: GitConfig, private_key_file: str) -> str:
    """GIT_SSH_COMMAND for MageML's git commands: the key, and for CodeCommit the user
    (the SSH key id), quoted for the shell git runs it in."""
    import shlex

    parts = ['ssh', '-i', shlex.quote(private_key_file)]
    url = getattr(git_config, 'remote_repo_link', None)
    username = getattr(git_config, 'username', None)
    if url and username:
        hostname = urlparse(url if url.startswith('ssh://') else f'ssh://{url}').hostname
        if hostname and hostname.startswith('git-codecommit'):
            _validate_hostname(hostname)
            parts += ['-o', shlex.quote(f'User={username}')]
    return ' '.join(parts)


def requirements_install_command(requirements_file: str) -> List[str]:
    """
    The command that installs a project's requirements.txt into MageML's Python, as the
    image does at start: uv, constrained to the versions MageML ships, or pip without uv.
    """
    import sys

    if shutil.which('uv'):
        command = ['uv', 'pip', 'install', '--python', sys.executable]
        constraints = os.getenv('MAGE_RUNTIME_CONSTRAINTS')
        if constraints and os.path.exists(constraints):
            command += ['--constraint', constraints]
        return command + ['--requirement', requirements_file]
    return [sys.executable, '-m', 'pip', 'install', '--requirement', requirements_file]


def add_host_to_known_hosts(remote_repo_link: str) -> bool:
    url = remote_repo_link
    if url and not url.startswith('ssh://'):
        url = f'ssh://{url}'

    hostname = urlparse(url).hostname
    if not hostname:
        return False

    # Reject hostnames containing shell metacharacters (`;`, `|`, `` ` ``, `$()`,
    # `&&`, whitespace, newlines, etc.) before they reach any subprocess call.
    _validate_hostname(hostname)

    known_hosts_dir = os.path.dirname(DEFAULT_KNOWN_HOSTS_FILE)
    if known_hosts_dir:
        os.makedirs(known_hosts_dir, exist_ok=True)

    # Use list-form subprocess: shell metacharacters in `hostname` cannot reach a
    # shell. Defense in depth on top of the regex check above. The keys are read
    # first: a failed scan returned True and later SSH calls failed without a reason.
    result = subprocess.run(
        ['ssh-keyscan', '-t', 'rsa', hostname],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    if result.returncode != 0 or not result.stdout.strip():
        return False

    with open(DEFAULT_KNOWN_HOSTS_FILE, 'ab') as known_hosts:
        known_hosts.write(result.stdout)
    return True


def get_access_token(git_config, repo_path: str) -> str:
    token = get_settings_value(GIT_ACCESS_TOKEN)
    overwrite_with_project_settings = get_bool_value(
        get_settings_value(GIT_OVERWRITE_WITH_PROJECT_SETTINGS)
    )
    if git_config and git_config.access_token_secret_name:
        token_from_secrets = get_secret_value(
            git_config.access_token_secret_name,
            repo_name=repo_path,
            suppress_warning=True,
        )
        if token_from_secrets and (not token or overwrite_with_project_settings):
            token = token_from_secrets

    return token


def build_authenticated_remote_url(remote_url: str, username: str, token: str) -> str:
    # https://[username]:[token]@github.com/[remote_url]
    url = urlsplit(remote_url)
    if remote_url.startswith('https://bitbucket.org/'):
        url = url._replace(netloc=f'x-token-auth:{token}@{url.netloc}')
    else:
        url = url._replace(netloc=f'{username}:{token}@{url.netloc}')
    return urlunsplit(url)


async def poll_process_with_timeout(
    proc: subprocess.Popen,
    error_message: str = None,
    timeout: int = 10,
) -> str:
    ct = 0
    return_code = None
    while ct < timeout * 2:
        return_code = proc.poll()
        if return_code is not None:
            proc.kill()
            break
        ct += 1
        await asyncio.sleep(0.5)

    if error_message is None:
        error_message = 'Error running Git process'

    if return_code is not None:
        out, err = proc.communicate()
        if return_code != 0:
            message = err.decode('UTF-8') if err else error_message
            raise ChildProcessError(message)
        else:
            return out.decode('UTF-8') if out else None

    if return_code is None:
        proc.kill()
        raise TimeoutError


def check_connection(git, remote_url: str) -> None:
    asyncio.run(validate_authentication_for_remote_url(git, remote_url))


async def check_connection_async(git, remote_name: str) -> None:
    proc = git.ls_remote(remote_name, 'HEAD', as_process=True)

    await poll_process_with_timeout(
        proc,
        error_message=(
            'Error connecting to remote, make sure your access token or SSH key is '
            'set up properly.'
        ),
        timeout=5,
    )


async def validate_authentication_for_remote_url(git, remote_url: str) -> None:
    proc = git.ls_remote(remote_url, 'HEAD', as_process=True)

    await poll_process_with_timeout(
        proc,
        error_message='Error connecting to remote, make sure your access is valid.',
    )


def execute_on_remote_branch(func: Callable, branch) -> None:
    """
    Decorator method for commands that need to connect to the remote repo. This decorator
    will configure and test SSH settings before executing the Git command.
    """
    auth_type = branch.auth_type
    git = branch.git
    git_config = branch.project.git_config
    remote_name = branch.remote.name
    remote_repo_link = branch.remote.url
    repo_path = branch.project.repo_path

    async def wrapper(*args, **kwargs):
        async def __add_host_to_known_hosts(remote_name: str):
            add_host_to_known_hosts(remote_name)
            await check_connection_async(git, remote_name)

        if AuthType.SSH == auth_type:
            url = f'ssh://{remote_repo_link}'
            hostname = urlparse(url).hostname

            private_key_file = create_ssh_keys(git_config, repo_path)
            git_ssh_cmd = ssh_command(git_config, private_key_file)

            with git.custom_environment(GIT_SSH_COMMAND=git_ssh_cmd):
                if not os.path.exists(DEFAULT_KNOWN_HOSTS_FILE):
                    add_host_to_known_hosts(remote_name)
                try:
                    await check_connection_async(git, remote_name)
                except ChildProcessError as err:
                    if 'Host key verification failed' in str(err):
                        if hostname:
                            await __add_host_to_known_hosts(remote_name)
                    else:
                        raise err
                except TimeoutError:
                    if hostname:
                        await __add_host_to_known_hosts(remote_name)
                    else:
                        raise TimeoutError(
                            """
Connecting to remote timed out, make sure your SSH key is set up properly
and your repository host is added as a known host. More information
here: https://github.com/jospablo777/mage-ml/blob/main/docs-md/guides/git/configure.md
"""
                        )
            return await func(*args, **kwargs)
        else:
            await check_connection_async(git, remote_name)
            return await func(*args, **kwargs)

    return wrapper


def get_oauth_client_id(provider: str) -> str:
    return f'{provider}_{get_project_uuid()}'


def get_oauth_access_token_for_user(
    user: User, provider: str = None
) -> Oauth2AccessToken:
    if not provider:
        provider = ProviderName.GHE if get_ghe_hostname() else ProviderName.GITHUB
    access_tokens = access_tokens_for_client(get_oauth_client_id(provider), user=user)
    if access_tokens:
        return access_tokens[0]
