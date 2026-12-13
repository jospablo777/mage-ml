"""
Reloads the settings backend when the project's metadata.yaml changes.

The observer watches the file's folder, not the file. A watch on the file itself missed
every save that replaces the file: MageML's own saves rename a complete new file over it
(I-927, I-929), and so do editors such as vim. Linux's inotify kept watching the replaced
file and reported nothing more; macOS's FSEvents reports nothing for a watch on a single file.
"""
import os
from typing import Optional

from watchdog.events import (
    EVENT_TYPE_CREATED,
    EVENT_TYPE_MODIFIED,
    EVENT_TYPE_MOVED,
    FileSystemEvent,
    FileSystemEventHandler,
)
from watchdog.observers import Observer

from mage_ai.data_preparation.repo_manager import update_settings_on_metadata_change

# Writes and replacements only: watchdog 6 also reports opens and closes on Linux, and every
# request reads metadata.yaml.
CHANGES = (EVENT_TYPE_CREATED, EVENT_TYPE_MODIFIED, EVENT_TYPE_MOVED)


def _normalized(path) -> str:
    if isinstance(path, bytes):
        path = os.fsdecode(path)
    return os.path.normcase(os.path.realpath(path))


class MetadataEventHandler(FileSystemEventHandler):
    def __init__(self, metadata_file: str):
        super().__init__()
        self.metadata_file = _normalized(metadata_file)

    def on_any_event(self, event: FileSystemEvent):
        if event.event_type not in CHANGES or event.is_directory:
            return
        paths = [event.src_path]
        if event.event_type == EVENT_TYPE_MOVED:
            # A rename over the file: the new content arrives under its name.
            paths = [getattr(event, 'dest_path', None) or event.src_path]
        if any(path and _normalized(path) == self.metadata_file for path in paths):
            update_settings_on_metadata_change()


def watch_metadata(metadata_file: str) -> Optional[Observer]:
    """Starts an observer that reloads settings when metadata_file changes; None when the
    system gives no watch. On Linux the user's inotify instances can be used up (editors
    take many, and 128 is a common limit): the server starts without the watch, as `mage
    start` exited with a traceback for it."""
    observer = Observer()
    try:
        observer.schedule(
            MetadataEventHandler(metadata_file),
            path=os.path.dirname(os.path.realpath(metadata_file)),
            recursive=False,
        )
        observer.start()
    except OSError as error:
        print(f'[WARNING] MageML cannot watch {metadata_file} for changes ({error}): a change '
              'made outside MageML applies when the server restarts. On Linux, more inotify '
              'instances: sudo sysctl fs.inotify.max_user_instances=1024')
        return None
    return observer
