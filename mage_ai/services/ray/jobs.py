"""
Ray's Jobs REST API (the dashboard's /api/jobs and /api/packages), without the ray package:
a block that runs on Ray (HEAVY_BLOCKS.md) goes there as a job whose working directory is a
zip of the project.

The zip holds the project's folder under its own name, so `mage run <name>` reads the same
variables directory as the server, and a marker file next to it, so Ray never takes the
folder for the zip's single top-level directory and strips it. The zip is the same bytes for
the same files (fixed times, sorted entries), so a project uploaded once is not uploaded
again.
"""
import hashlib
import io
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from typing import Dict, Optional, Tuple

# Never part of the package: version control, caches, outputs and environments.
SKIPPED_FOLDERS = {
    '.git', '.mage', '.venv', 'venv', '__pycache__', 'node_modules', 'mage_data',
    '.ipynb_checkpoints', '.pytest_cache', '.ruff_cache',
}
MARKER = 'mage-ray-package.txt'
TERMINAL = ('SUCCEEDED', 'FAILED', 'STOPPED')
ZIP_TIME = (1980, 1, 1, 0, 0, 0)
_MEMORY = re.compile(r'^\s*(\d+(?:\.\d+)?)\s*(Ki|Mi|Gi|Ti|K|M|G|T)?\s*$')
_UNITS = {None: 1, 'K': 1000, 'M': 1000**2, 'G': 1000**3, 'T': 1000**4,
          'Ki': 1024, 'Mi': 1024**2, 'Gi': 1024**3, 'Ti': 1024**4}


class RayError(RuntimeError):
    pass


def memory_bytes(value) -> int:
    """16Gi, 512M or a number of bytes, as bytes."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return int(value)
    match = _MEMORY.match(str(value))
    if not match:
        raise RayError(f'memory {value!r} is a size such as 16Gi, 512Mi or 2G.')
    return int(float(match.group(1)) * _UNITS[match.group(2)])


def package(project_path: str) -> Tuple[bytes, str]:
    """The project as a zip under its folder name, and a digest of the zip."""
    project_path = os.path.abspath(project_path)
    name = os.path.basename(project_path.rstrip(os.sep))
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_DEFLATED) as archive:
        for root, folders, files in os.walk(project_path):
            folders[:] = sorted(f for f in folders if f not in SKIPPED_FOLDERS)
            for file_name in sorted(files):
                if file_name.endswith('.pyc'):
                    continue
                path = os.path.join(root, file_name)
                if not os.path.isfile(path):
                    continue
                relative = os.path.relpath(path, project_path).replace(os.sep, '/')
                info = zipfile.ZipInfo(f'{name}/{relative}', date_time=ZIP_TIME)
                info.external_attr = (os.stat(path).st_mode & 0o777) << 16
                info.compress_type = zipfile.ZIP_DEFLATED
                with open(path, 'rb') as file:
                    archive.writestr(info, file.read())
        marker = zipfile.ZipInfo(MARKER, date_time=ZIP_TIME)
        archive.writestr(marker, f'{name}\n')
    data = buffer.getvalue()
    return data, hashlib.sha256(data).hexdigest()[:32]


class RayJobs:
    def __init__(self, address: str, headers: Optional[Dict[str, str]] = None,
                 timeout: float = 60):
        if not address:
            raise RayError('No Ray address: set address in ray_executor_config, or RAY_ADDRESS, '
                           'to the dashboard, such as http://ray-head:8265.')
        self.address = address.rstrip('/')
        self.headers = dict(headers or {})
        self.timeout = timeout

    def _request(self, method: str, path: str, body: Optional[Dict] = None,
                 data: Optional[bytes] = None) -> Tuple[int, bytes]:
        headers = dict(self.headers)
        if body is not None:
            data = json.dumps(body).encode()
            headers['Content-Type'] = 'application/json'
        request = urllib.request.Request(f'{self.address}{path}', data=data, method=method,
                                         headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as error:
            return error.code, error.read()
        except OSError as error:
            raise RayError(f'Ray at {self.address} did not answer: {error}') from None

    def _json(self, method: str, path: str, body: Optional[Dict] = None) -> Dict:
        status, content = self._request(method, path, body=body)
        if status >= 400:
            message = content.decode(errors='replace').strip()
            raise RayError(f'Ray answered {status} to {method} {path}: {message[:500]}')
        return json.loads(content or b'{}')

    def upload(self, data: bytes, digest: str) -> str:
        """The package's URI for runtime_env.working_dir; uploaded unless Ray has it."""
        name = f'_ray_pkg_mage_{digest}.zip'
        path = f'/api/packages/gcs/{name}'
        status, _content = self._request('GET', path)
        if status != 200:
            status, content = self._request('PUT', path, data=data)
            if status >= 400:
                raise RayError(f'The project could not be uploaded to Ray ({status}): '
                               f'{content.decode(errors="replace")[:500]}')
        return f'gcs://{name}'

    def submit(self, entrypoint: str, runtime_env: Dict, submission_id: str,
               resources: Optional[Dict] = None, metadata: Optional[Dict] = None) -> str:
        body = dict(entrypoint=entrypoint, runtime_env=runtime_env,
                    submission_id=submission_id, metadata=metadata or {})
        resources = resources or {}
        if resources.get('cpu') is not None:
            body['entrypoint_num_cpus'] = float(resources['cpu'])
        if resources.get('gpu') is not None:
            body['entrypoint_num_gpus'] = float(resources['gpu'])
        if resources.get('memory') is not None:
            body['entrypoint_memory'] = memory_bytes(resources['memory'])
        answer = self._json('POST', '/api/jobs/', body)
        return answer.get('submission_id') or answer.get('job_id') or submission_id

    def status(self, submission_id: str) -> Dict:
        return self._json('GET', f'/api/jobs/{urllib.parse.quote(submission_id)}')

    def logs(self, submission_id: str) -> str:
        return self._json('GET',
                          f'/api/jobs/{urllib.parse.quote(submission_id)}/logs').get('logs', '')

    def stop(self, submission_id: str) -> None:
        try:
            self._json('POST', f'/api/jobs/{urllib.parse.quote(submission_id)}/stop')
        except RayError:
            pass
