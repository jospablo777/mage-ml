"""
Threads that query MageML's database for the server (asyncio.to_thread, run_in_executor)
give their connection back when their task ends (I-919).

Sessions are per thread (scoped_session), and a session that read something keeps its
transaction, and so a pooled connection, until it commits, rolls back or closes. The
server's default executor runs up to min(32, CPUs + 4) threads; each that had queried kept
a connection, and with the pool SQLite, MySQL and SQL Server get (5 and 10 more) the server
ran out: requests waited 30 s for a connection and answered 500, the main thread blocked
behind the idle threads.

ReleasingExecutor, the server's default executor, ends the thread's read transaction after
each task. It commits only a session with nothing to write, and keeps its objects as they
are (no expiry), so what a task returns stays usable.
"""
from concurrent.futures import ThreadPoolExecutor


def release_connection() -> bool:
    """Ends this thread's read transaction, so its pooled connection goes back to the pool;
    True when it did. A session with changes not yet written is left alone."""
    from mage_ai.orchestration.db import db_connection

    session = db_connection.session
    if session is None or not session.registry.has():
        return False
    current = session()
    if not current.in_transaction() or current.new or current.dirty or current.deleted:
        return False
    previous = current.expire_on_commit
    current.expire_on_commit = False
    try:
        current.commit()
    except Exception:
        current.rollback()
    finally:
        current.expire_on_commit = previous
    return True


class ReleasingExecutor(ThreadPoolExecutor):
    def submit(self, fn, /, *args, **kwargs):
        def run():
            try:
                return fn(*args, **kwargs)
            finally:
                try:
                    release_connection()
                except Exception:
                    pass

        return super().submit(run)


def install(loop) -> ReleasingExecutor:
    """The executor asyncio.to_thread and run_in_executor(None, ...) use on this loop."""
    executor = ReleasingExecutor(thread_name_prefix='mage-db')
    loop.set_default_executor(executor)
    return executor
