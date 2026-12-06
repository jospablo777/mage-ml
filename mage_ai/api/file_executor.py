"""Bound the blocking filesystem and JSON work done by the Files API."""

import asyncio
import contextvars
from functools import partial

from mage_ai.orchestration.db.threads import ReleasingExecutor

# Its threads give back a database connection they used (I-919).
_executor = ReleasingExecutor(max_workers=2, thread_name_prefix='mage-files')


async def run_file_work(func, *args, **kwargs):
    loop = asyncio.get_running_loop()
    context = contextvars.copy_context()
    return await loop.run_in_executor(_executor, partial(context.run, func, *args, **kwargs))
