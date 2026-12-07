# Project files: writing them safely

A project's files are its code and settings: each pipeline's `metadata.yaml` and
`triggers.yaml`, block code, the project's `metadata.yaml`, `datasets.yaml`, `shares.yaml`,
`global_data_products.yaml`. The server, the scheduler, kernels and a second server on the
project read them while others write them. These rules came from soaks that broke them
(the stabilization audit of 2026-12, I-927 to I-943); code that writes project files keeps
them.

## Write whole: `safe_write`

`mage_ai.shared.io.safe_write` and `safe_write_async` write a new file beside the target
(`.<name>.<random>.writing`) and rename it over the target. A reader sees the old content or
the new, never an empty or half-written file; a crash or a full disk leaves the old file.
Truncating and writing in place gave readers `{}` under load ("Invalid pipeline config",
I-927) and made runs read empty block code (I-929).

- The file's mode is kept, and a symlink is written through to its target.
- Errors name the target, not the temporary file.
- Code that copies or lists whole folders skips a write in progress with
  `is_partial_write(name)` (archives, promotion bundles, file versions, the file tree;
  I-932).

## Change one at a time, from what is saved

A file that holds many things (a pipeline's blocks, every dataset) is read, changed and
written back. Two changes at once each wrote the copy they had read, and one was lost
silently: 33 of 40 blocks added at once (I-933).

- A project's pipelines: `mage_ai.data_preparation.models.pipeline_changes`
  (`.mage/pipelines.lock`). `Pipeline.add_block`, `delete_block`, `update`, variables and
  the block, widget and variable APIs hold it. Coroutines use `changing_async`, which waits
  without holding the event loop; a change that waits 30 s answers 409.
- Inside the lock, start from the file as saved: `Pipeline._reload_if_saved_by_another()`
  reloads only when another writer saved since this object read or wrote it (inode, mtime,
  size), since a reload makes new `Block` objects and callers hold theirs.
- `datasets.yaml`, `global_data_products.yaml`, the Delta Sharing tokens: each has its own
  lock with `mage_ai.shared.file_lock.locked`.
- The locks are `flock`: they hold across the server, the scheduler, kernels and processes
  on one machine. Storage shared by several machines must support it.

## Watch folders, not files

A watch on a file follows the file the rename replaced: on Linux it never fires again, and
macOS reports nothing for a watch on one file. Watch the folder and filter by name
(`mage_ai.server.file_observer`, I-931).

## The gateway answers some routes too

The Rust gateway (`crates/service/src/gateway_shadow`) serves pipeline runs, block runs and
logs itself. A change to one of those answers in the Python server is made there too, in
the same change: CI's gateway test compares both (I-943).

## How to test a change

- A unit test with readers and writers in threads (`tests/shared/test_io.py`,
  `tests/data_preparation/models/test_pipeline_changes.py`), failing on the old code.
- The soaks of the audit (8 writers on one pipeline, block code saved while runs read it, a
  full disk on a disk image) are described with their numbers in the audit notes.
