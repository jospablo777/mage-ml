import os
import urllib.parse
from pathlib import Path

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GenericResource import GenericResource
from mage_ai.data_preparation.git import Git
from mage_ai.data_preparation.models.file import (
    File,
    FileNotInProjectError,
    ensure_path_is_in_directory,
)
from mage_ai.settings.utils import base_repo_path


def _refused(message: str):
    error = ApiError.RESOURCE_INVALID.copy()
    error.update(message=message)
    return ApiError(error)


def _file_in_repository(git_manager, file_path: str):
    """
    (path relative to the repository, absolute path) of a file the repository shows: inside
    its folder once symlinks are resolved, outside .git, and not ignored by git. The check
    compared path prefixes without resolving symlinks, an absolute path replaced the folder,
    and with no repository configured the folder was the server's working directory, so any
    signed-in user, viewers included, read files such as the server's session key (L-287).
    """
    if git_manager.repo is None:
        raise _refused('Git is not set up for this project.')
    root = os.path.realpath(git_manager.repo_path)
    try:
        absolute = ensure_path_is_in_directory(os.path.join(root, file_path), root)
    except FileNotInProjectError:
        raise _refused(f'{file_path} is not in the git repository.')
    relative = os.path.relpath(absolute, root)
    if relative == '.' or relative.split(os.sep)[0] == '.git':
        raise _refused(f'{file_path} is not a file of the git repository.')
    try:
        ignored = git_manager.repo.ignored(relative)
    except Exception:
        ignored = []
    if ignored:
        raise _refused(f'{file_path} is ignored by git.')
    return relative, absolute


def _check_branch(branch) -> None:
    """A branch name is never a git option: --output=PATH made git show write a file."""
    if branch and str(branch).startswith('-'):
        raise _refused(f'{branch} is not a branch name.')


class GitFileResource(GenericResource):
    @classmethod
    async def member(self, pk, user, **kwargs):
        query = kwargs.get('query', {})

        git_manager = Git.get_manager(user=user)

        file_path = urllib.parse.unquote(pk)

        derive = query.get('derive', [False])
        if derive:
            derive = derive[0]

        if derive:
            try:
                diff = Path(git_manager.repo_path).relative_to(base_repo_path())
            except ValueError:
                diff = git_manager.repo_path
            try:
                file_path = str(Path(file_path).relative_to(diff))
            except ValueError:
                pass

        file_path, file_path_absolute = _file_in_repository(git_manager, file_path)

        file = File.from_path(file_path_absolute)
        if not file.exists():
            file = File.from_path(file_path_absolute, '')

        modified_files = git_manager.modified_files
        is_modified = file_path in modified_files

        base_branch = query.get('base_branch', [git_manager.current_branch])
        if base_branch:
            base_branch = base_branch[0]
        compare_branch = query.get('compare_branch', [git_manager.current_branch])
        if compare_branch:
            compare_branch = compare_branch[0]
        for branch in (base_branch, compare_branch):
            _check_branch(branch)

        content_from_base = None
        content_from_compare = None
        error = None

        if is_modified:
            import git

            try:
                content_from_base = git_manager.show_file_from_branch(base_branch, file_path)
                if base_branch == compare_branch:
                    content_from_compare = content_from_base
                elif compare_branch:
                    content_from_compare = git_manager.show_file_from_branch(
                        compare_branch,
                        file_path,
                    )
                else:
                    content_from_compare = file.content
            except git.exc.GitCommandError as err:
                error = str(err)

        return self(dict(
            content=file.content() if os.path.isfile(file.file_path) else None,
            content_from_base=content_from_base,
            content_from_compare=content_from_compare,
            error=error,
            filename=file_path,
            modified=is_modified,
        ), user, **kwargs)
