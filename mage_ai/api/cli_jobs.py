"""
A mage command the app starts in a process of its own (mage verify-fusion, mage reproduce):
it writes its log and a JSON report to a temporary folder, which the app reads while it runs
and after it ends.
"""
import json
import os
import shutil
import subprocess
import tempfile
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional

from mage_ai.shared.processes import (
    HAS_PROCESS_GROUPS,
    stop_process_group,
    supervised_command,
)


@dataclass
class CliJob:
    process: subprocess.Popen
    directory: str
    started_at: float
    finished_at: Optional[float] = None
    stopped: bool = False

    @property
    def log_path(self) -> str:
        return os.path.join(self.directory, 'log.txt')

    @property
    def report_path(self) -> str:
        return os.path.join(self.directory, 'report.json')

    @classmethod
    def start(
        cls,
        command: Callable[[str], List[str]],
        prefix: str,
        cwd: Optional[str] = None,
        **fields,
    ) -> 'CliJob':
        """Starts `command(report_path)`; it stops with the server (supervised_command)."""
        directory = tempfile.mkdtemp(prefix=prefix)
        with open(os.path.join(directory, 'log.txt'), 'w', encoding='utf-8') as log:
            process = subprocess.Popen(
                supervised_command(command(os.path.join(directory, 'report.json'))),
                cwd=cwd,
                env={**os.environ, 'PYTHONUNBUFFERED': '1', 'NO_COLOR': '1'},
                start_new_session=HAS_PROCESS_GROUPS,
                stderr=subprocess.STDOUT,
                stdout=log,
            )
        return cls(process=process, directory=directory, started_at=time.time(), **fields)

    def running(self) -> bool:
        return self.process.poll() is None

    def stop(self) -> None:
        if self.running():
            self.stopped = True
            stop_process_group(self.process)

    def remove(self) -> None:
        shutil.rmtree(self.directory, ignore_errors=True)

    def state(self) -> Dict:
        """Its status (running, stopped, error, passed or failed), log so far and report."""
        code = self.process.poll()
        if code is not None and self.finished_at is None:
            self.finished_at = time.time()
        try:
            with open(self.log_path, encoding='utf-8', errors='replace') as file:
                log = file.read()
        except FileNotFoundError:
            log = ''
        report = None
        if code is not None and os.path.exists(self.report_path):
            with open(self.report_path, encoding='utf-8') as file:
                report = json.load(file)
        if code is None:
            status = 'running'
        elif self.stopped:
            status = 'stopped'
        elif report is None:
            status = 'error'
        else:
            status = 'passed' if report.get('passed') else 'failed'
        return dict(
            finished_at=self.finished_at,
            log=log,
            report=report,
            started_at=self.started_at,
            status=status,
        )
