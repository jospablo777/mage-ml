import os
import shutil
import traceback
from typing import Callable, Iterable, List, Optional, Union

import aiofiles


def chmod(path: Union[str, os.PathLike], mode: int, append: bool = True) -> None:
    """Recursively runs chmod against the path and either adds or sets the permission

    Args:
        path (Union[str, os.PathLike]): Path to recursively run chmod on
        mode (int): Permissions in octal e.g. 0o0700 for rwx for owner
        append (bool, optional):
            Whether to extend the permissions by appending or set them. Defaults to True.
    """
    try:
        current_mode = os.stat(path).st_mode
        if append:
            mode = current_mode | mode

        os.chmod(path, mode)
        for dirpath, _dirnames, filenames in os.walk(path):
            os.chmod(dirpath, mode)
            for filename in filenames:
                # Files in the folder get the read and write bits and keep their own execute
                # bits: the folder's mode made every copied file executable (a new pipeline's
                # metadata.yaml among them).
                file_path = os.path.join(dirpath, filename)
                file_mode = os.stat(file_path).st_mode if append else 0
                os.chmod(file_path, file_mode | (mode & ~0o111))
    except Exception:
        traceback.print_exc()


def copy_tree_as_new(
    source: Union[str, os.PathLike],
    destination: Union[str, os.PathLike],
    skip: Iterable[str] = (),
) -> None:
    """Copies a folder as new folders and files: their modes come from the user's umask and
    their times are now, as for files the user makes. shutil.copytree keeps the source's
    modes and times: a project made under umask 077 had files every user could read, and a
    Rust SDK copied with times older than the last build was not rebuilt by Cargo.
    Names in skip are left out at any depth. Symbolic links and execute bits are not kept.
    """
    skip = set(skip)
    os.makedirs(destination)
    for folder, folders, files in os.walk(source):
        folders[:] = [name for name in folders if name not in skip]
        target = os.path.join(destination, os.path.relpath(folder, source))
        for name in folders:
            os.makedirs(os.path.join(target, name))
        for name in files:
            if name not in skip:
                shutil.copyfile(os.path.join(folder, name), os.path.join(target, name))


def copy_missing_files(
    source: Union[str, os.PathLike],
    destination: Union[str, os.PathLike],
) -> List[str]:
    """copy_tree_as_new into a folder that exists: its files stay. Returns their paths."""
    kept = []
    for folder, folders, files in os.walk(source):
        folders[:] = sorted(name for name in folders if name != '__pycache__')
        relative = os.path.relpath(folder, source)
        os.makedirs(os.path.join(destination, relative), exist_ok=True)
        for name in sorted(files):
            path = os.path.normpath(os.path.join(relative, name))
            target = os.path.join(destination, path)
            if os.path.lexists(target):
                kept.append(path)
            else:
                shutil.copyfile(os.path.join(folder, name), target)
    return kept


# safe_write's file in progress: ".<name>.<random>.writing" beside the target.
PARTIAL_WRITE_SUFFIX = '.writing'
# Bytes of the target's name a temporary file name keeps (with a dot, 8 random characters and
# the suffix, well under the 255 bytes of a name).
TEMPORARY_NAME_BYTES = 200


def is_partial_write(name: str) -> bool:
    """Whether a file name is a safe_write in progress: code that copies or lists a whole
    folder (archives, bundles, versions) leaves it out; it is renamed or gone a moment later."""
    name = os.path.basename(name)
    return name.startswith('.') and name.endswith(PARTIAL_WRITE_SUFFIX)


def _prepare_temporary(filepath: str, write_mode: str):
    """A new file beside the target (same file system, so the rename is atomic), with the
    target's permissions, holding its content first when appending."""
    import stat
    import tempfile

    target = os.path.realpath(filepath)
    directory = os.path.dirname(target) or '.'
    # The target's name, cut to leave room for the random part and the suffix: a file whose
    # name took most of the 255 bytes a name can have could not be written at all.
    name = os.fsencode(os.path.basename(target))[:TEMPORARY_NAME_BYTES]
    descriptor, temporary = tempfile.mkstemp(
        prefix=f'.{name.decode("utf-8", "ignore")}.', suffix=PARTIAL_WRITE_SUFFIX,
        dir=directory,
    )
    os.close(descriptor)
    if os.path.isfile(target):
        os.chmod(temporary, stat.S_IMODE(os.stat(target).st_mode))
        if 'a' in write_mode:
            shutil.copyfile(target, temporary)
    else:
        umask = os.umask(0)
        os.umask(umask)
        os.chmod(temporary, 0o666 & ~umask)
    return target, temporary


def _about(error: OSError, target: str, temporary: Optional[str] = None) -> OSError:
    """The error about the file being saved, not the temporary one beside it: a full disk
    said '.metadata.yaml.yl5t3y9j.writing' (I-938)."""
    if error.filename in (None, temporary) or (
        error.filename and is_partial_write(str(error.filename))
    ):
        found = OSError(error.errno, error.strerror, target)
        found.__cause__ = error
        return found
    return error


def _encoding(write_mode: str) -> Optional[str]:
    return None if 'b' in write_mode else 'utf-8'


def safe_write(
    filepath: str, content: str, write_func: Optional[Callable] = None, write_mode: str = 'w'
):
    """
    Writes the file whole into a new file beside it, then renames it over the target: a
    reader sees the old content or the new, never an empty or half-written file. It was
    rewritten in place, so a pipeline saved while the editor or the scheduler read it read
    {} ("Invalid pipeline config", I-927), and writers at once shared one backup path.
    A symlink is written through to its target.
    """
    try:
        target, temporary = _prepare_temporary(filepath, write_mode)
    except OSError as error:
        raise _about(error, filepath)
    try:
        with open(temporary, write_mode, encoding=_encoding(write_mode)) as fp:
            if write_func is not None:
                write_func(fp, content)
            else:
                fp.write(content)
        os.replace(temporary, target)
    except OSError as error:
        raise _about(error, target, temporary)
    finally:
        if os.path.exists(temporary):
            os.remove(temporary)


async def safe_write_async(
    filepath: str, content: str, write_func: Optional[Callable] = None, write_mode: str = 'w'
):
    """safe_write, with the writing awaited (aiofiles)."""
    try:
        target, temporary = _prepare_temporary(filepath, write_mode)
    except OSError as error:
        raise _about(error, filepath)
    try:
        async with aiofiles.open(
            temporary, mode=write_mode, encoding=_encoding(write_mode),
        ) as fp:
            if write_func is not None:
                await write_func(fp, content)
            else:
                await fp.write(content)
        os.replace(temporary, target)
    except OSError as error:
        raise _about(error, target, temporary)
    finally:
        if os.path.exists(temporary):
            os.remove(temporary)


async def read_last_line_async(file_path: str) -> str:
    if not file_path:
        return

    # https://stackoverflow.com/questions/46258499/how-to-read-the-last-line-of-a-file-in-python
    async with aiofiles.open(file_path, mode='rb') as f:
        # catch OSError in case of a one line file
        try:
            f.seek(-2, os.SEEK_END)
            while f.read(1) != b'\n':
                f.seek(-2, os.SEEK_CUR)
        except OSError:
            f.seek(0)

        return f.readline().decode()
