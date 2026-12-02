"""
Managing a project's Python workers (python_workers/<name>/), for the Workers page and its
API: what each installs and where it is used, its packages changed safely, its packages
updated and its vulnerabilities fixed after a preview, and a worker removed only when no
block uses it. Preparing and running a worker is environments.py's.

Every change is locked in a copy of the worker first: the worker's own files change only
when uv locked the change, so a bad version range never leaves a worker that cannot be
prepared. A preview is applied as it was shown, or not at all when the worker changed since.

The package, lowest layer first (a module imports only from the ones above it
in this list):

    base           What the rest shares
    locking        Changing a worker safely
    versions       Packages a worker's lock holds back from their newest release, and why;
                   older releases a change would lock
    audits         Vulnerability audits of a worker's lock, cached and refreshed in the
                   background
    listing        Where each worker is used, and the overview and detail of the Workers
                   page
    changes        Creating a worker, changing its packages or its pyproject
    removal        Removing a worker that no block uses
"""
from .audits import (  # noqa: F401
    audit,
    audit_stale_in_background,
    cached_audit,
)
from .base import (  # noqa: F401
    AUDIT_SECONDS,
    MAGEML_PACKAGES,
    PREVIEW_SECONDS,
    mageml_environment,
    server_platform,
)
from .changes import (  # noqa: F401
    apply,
    create,
    preview,
    save_pyproject,
    update,
)
from .listing import (  # noqa: F401
    detail,
    overview,
    usage,
)
from .locking import (  # noqa: F401
    LOCK_TIMEOUT,
    PYARROW_NOTE,
)
from .removal import (  # noqa: F401
    PREPARE_WAIT_SECONDS,
    delete,
)
from .versions import (  # noqa: F401
    HELD_BACK_CHECKS,
    cached_held_back,
    held_back,
)
