"""
Promotion of server pipelines between environments (dev, staging, prod). A source project
proposes a pipeline to another MageML project, on another server (`url`) or in a folder of
this machine (`path`), listed in its environments.yaml:

    environments:
      staging:
        url: https://staging.example.com
        api_key: "{{ env_var('STAGING_MAGE_API_KEY') }}"
        token: "{{ env_var('STAGING_MAGE_TOKEN') }}"
      prod:
        path: ../prod_project

The proposal is a bundle: the pipeline's folder (metadata.yaml, triggers.yaml) and its block
files, with a manifest (who, when, a note, each file's SHA-256, the source's git commit and
newest change preview when there are). The target keeps it under .mage/promotions/<id>/ with
its diff against the target's files, and the other target pipelines that use a block file it
changes. Someone approves it there (the Promotions page, `mage promotions approve`, PUT
/api/promotions/<id>): the target's files are kept as before.zip and the bundle's written.
Refused when a target file changed since the diff was made. A rejection writes nothing; a
roll back writes before.zip again (only the newest applied promotion of a pipeline). The
target decides whether approval is needed (`promotions: {require_approval: false}` in its
metadata.yaml applies at once), never the source.

Design: do_not_commit/mage_modernization_plan/PROMOTIONS.md.
"""
import base64
import contextlib
import difflib
import fcntl
import hashlib
import io
import json
import os
import secrets
import socket
import subprocess
import zipfile
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Dict, Iterator, List, Optional, Tuple

import yaml

from mage_ai.shared.io import is_partial_write

PROMOTIONS_DIR = Path('.mage') / 'promotions'
ENVIRONMENTS_FILE = 'environments.yaml'
PENDING, APPLIED, REJECTED, ROLLED_BACK = 'pending', 'applied', 'rejected', 'rolled_back'
# A bundle and the files in it, uncompressed: a pipeline's code, not its data.
MAX_BUNDLE_BYTES = 50 * 1024 * 1024
MAX_DIFF_LINES = 2000


class PromotionError(Exception):
    pass


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def _sha(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _block_folders() -> set:
    from mage_ai.data_preparation.models.constants import BLOCK_TYPE_DIRECTORY_NAME

    return set(BLOCK_TYPE_DIRECTORY_NAME.values()) | {'custom', 'dbt'}


def allowed_path(relative: str, pipeline_uuid: str) -> bool:
    """A bundle's file: inside the project, in the pipeline's folder or a block folder."""
    if not relative or '\\' in relative or relative.startswith('/'):
        return False
    parts = PurePosixPath(relative).parts
    if any(part in ('', '.', '..') for part in parts) or len(parts) < 2:
        return False
    if parts[0] == 'pipelines':
        return len(parts) >= 3 and parts[1] == pipeline_uuid
    return parts[0] in _block_folders()


# ---------------------------------------------------------------- the source side


def pipeline_files(pipeline) -> Dict[str, bytes]:
    """The pipeline's folder and its blocks' files, by path relative to the project."""
    repo = os.path.realpath(pipeline.repo_path)
    files: Dict[str, bytes] = {}

    def add(path: str) -> None:
        real = os.path.realpath(path)
        if not real.startswith(repo + os.sep) or not os.path.isfile(real):
            return
        relative = os.path.relpath(real, repo).replace(os.sep, '/')
        if allowed_path(relative, pipeline.uuid):
            files[relative] = Path(real).read_bytes()

    for root, folders, names in os.walk(pipeline.dir_path):
        folders[:] = [f for f in folders if not f.startswith('.') and f != '__pycache__']
        for name in names:
            if not name.endswith('.pyc') and not is_partial_write(name):
                add(os.path.join(root, name))
    mappings = [pipeline.blocks_by_uuid, pipeline.callbacks_by_uuid,
                pipeline.conditionals_by_uuid, pipeline.widgets_by_uuid]
    for extension in (pipeline.extensions or {}).values():
        mappings.append(extension.get('blocks_by_uuid') or {})
    for mapping in mappings:
        for block in mapping.values():
            try:
                path = block.file_path
            except Exception:
                continue
            if path:
                add(path)
    return files


def _git_commit(repo_path: str) -> Optional[str]:
    try:
        result = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=repo_path, timeout=10,
                                capture_output=True, text=True)
    except (OSError, subprocess.SubprocessError):
        return None
    return result.stdout.strip() or None if result.returncode == 0 else None


def _change_preview(pipeline) -> Optional[Dict]:
    """The pipeline's newest change preview, summed up, when it has one."""
    try:
        from mage_ai.orchestration import previews

        found = previews.listed(pipeline)
    except Exception:
        return None
    if not found:
        return None
    newest = found[0]
    return {key: value for key, value in newest.items() if not isinstance(value, (dict, list))
            or key == 'summary'}


def build_bundle(pipeline, proposed_by: str, note: str = '') -> bytes:
    files = pipeline_files(pipeline)
    if not files:
        raise PromotionError(f'Pipeline {pipeline.uuid} has no files to promote.')
    manifest = dict(
        pipeline_uuid=pipeline.uuid,
        source_project=os.path.basename(os.path.realpath(pipeline.repo_path)),
        source_host=socket.gethostname(),
        source_commit=_git_commit(pipeline.repo_path),
        proposed_by=proposed_by,
        proposed_at=_now(),
        note=note or '',
        files={path: _sha(content) for path, content in sorted(files.items())},
        change_preview=_change_preview(pipeline),
    )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_DEFLATED) as bundle:
        bundle.writestr('manifest.json', json.dumps(manifest, indent=2))
        for path, content in sorted(files.items()):
            bundle.writestr(f'files/{path}', content)
    return buffer.getvalue()


def environments(repo_path: str) -> Dict[str, Dict]:
    """The project's environments.yaml, its env_var() and other templates rendered."""
    path = Path(repo_path) / ENVIRONMENTS_FILE
    if not path.is_file():
        return {}
    from jinja2 import Template

    from mage_ai.data_preparation.shared.utils import get_template_vars

    try:
        loaded = yaml.safe_load(Template(path.read_text(encoding='utf-8')).render(
            **get_template_vars(),
        )) or {}
    except Exception as error:
        raise PromotionError(f'{ENVIRONMENTS_FILE} could not be read: {error}')
    found = (loaded.get('environments') if isinstance(loaded, dict) else None) or {}
    if not isinstance(found, dict):
        raise PromotionError(f'{ENVIRONMENTS_FILE}: environments is a mapping of names.')
    result = {}
    for name, settings in found.items():
        if not isinstance(settings, dict) or bool(settings.get('url')) == bool(
            settings.get('path')
        ):
            raise PromotionError(
                f'{ENVIRONMENTS_FILE}: environment {name} has a url (another server) or a '
                'path (a project on this machine), one of them.'
            )
        result[str(name)] = settings
    return result


def describe_environments(repo_path: str) -> List[Dict]:
    """The environments without their secrets, for the editor's Promote menu."""
    return [
        dict(name=name, kind='url' if settings.get('url') else 'path',
             target=settings.get('url') or settings.get('path'))
        for name, settings in environments(repo_path).items()
    ]


def propose(repo_path: str, pipeline_uuid: str, environment: str, proposed_by: str,
            note: str = '') -> Dict:
    """Sends the pipeline to an environment; returns the promotion the target made."""
    from mage_ai.data_preparation.models.pipeline import Pipeline

    targets = environments(repo_path)
    if environment not in targets:
        names = ', '.join(targets) or 'none'
        raise PromotionError(
            f'No environment {environment} in {ENVIRONMENTS_FILE} (environments: {names}).'
        )
    settings = targets[environment]
    pipeline = Pipeline.get(pipeline_uuid, repo_path=repo_path)
    bundle = build_bundle(pipeline, proposed_by, note)
    if settings.get('path'):
        target = Path(settings['path'])
        if not target.is_absolute():
            target = Path(repo_path) / target
        if not (target / 'metadata.yaml').is_file():
            raise PromotionError(f'Environment {environment}: {target} is not a MageML project.')
        return receive(str(target.resolve()), bundle, received_by=proposed_by)
    return _send(settings, environment, bundle, note)


def _send(settings: Dict, environment: str, bundle: bytes, note: str) -> Dict:
    import requests

    url = str(settings['url']).rstrip('/') + '/api/promotions'
    headers = {'Content-Type': 'application/json'}
    if settings.get('api_key'):
        headers['X-API-KEY'] = str(settings['api_key'])
    if settings.get('token'):
        headers['Authorization'] = f"Bearer {settings['token']}"
    body = dict(promotion=dict(bundle=base64.b64encode(bundle).decode(), note=note or ''))
    try:
        response = requests.post(url, json=body, headers=headers,
                                 params=dict(_http_error_codes='true'), timeout=120)
    except requests.RequestException as error:
        raise PromotionError(f'Environment {environment} at {url} did not answer: {error}')
    try:
        answer = response.json()
    except ValueError:
        answer = {}
    if response.status_code >= 400 or answer.get('error'):
        message = (answer.get('error') or {}).get('message') or response.text[:300]
        raise PromotionError(
            f'Environment {environment} refused the promotion ({response.status_code}): {message}'
        )
    return answer.get('promotion') or {}


# ---------------------------------------------------------------- the target side


def _folder(repo_path: str, promotion_id: Optional[str] = None) -> Path:
    base = Path(repo_path) / PROMOTIONS_DIR
    if promotion_id is None:
        return base
    # Ids are a time and six hex digits; a long one failed os.stat with "File name too
    # long" and the API answered 500.
    if not promotion_id or '/' in promotion_id or promotion_id.startswith('.') or \
            len(promotion_id) > 100:
        raise PromotionError(f'No promotion {promotion_id}.')
    return base / promotion_id


@contextlib.contextmanager
def _locked(repo_path: str) -> Iterator[None]:
    """One decision at a time on a project's promotions, across processes."""
    base = _folder(repo_path)
    base.mkdir(parents=True, exist_ok=True)
    with open(base / '.lock', 'a', encoding='utf-8') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def _read_bundle(content: bytes) -> Tuple[Dict, Dict[str, bytes]]:
    if len(content) > MAX_BUNDLE_BYTES:
        raise PromotionError('The bundle is larger than a pipeline\'s code can be.')
    try:
        archive = zipfile.ZipFile(io.BytesIO(content))
    except zipfile.BadZipFile:
        raise PromotionError('The bundle is not a zip file.')
    with archive:
        if sum(info.file_size for info in archive.infolist()) > MAX_BUNDLE_BYTES:
            raise PromotionError('The bundle\'s files are larger than a pipeline\'s code can be.')
        try:
            manifest = json.loads(archive.read('manifest.json'))
        except (KeyError, ValueError):
            raise PromotionError('The bundle has no manifest.')
        pipeline_uuid = manifest.get('pipeline_uuid')
        listed = manifest.get('files')
        if not isinstance(pipeline_uuid, str) or not isinstance(listed, dict) or not listed:
            raise PromotionError('The bundle\'s manifest names no pipeline or files.')
        files = {}
        for info in archive.infolist():
            if info.is_dir() or info.filename == 'manifest.json':
                continue
            relative = info.filename[len('files/'):] if info.filename.startswith(
                'files/') else None
            if relative is None or not allowed_path(relative, pipeline_uuid):
                raise PromotionError(
                    f'The bundle has a file outside the pipeline and its blocks: '
                    f'{info.filename!r}.'
                )
            files[relative] = archive.read(info)
    if set(files) != set(listed):
        raise PromotionError('The bundle\'s files are not the ones its manifest lists.')
    for path, content in files.items():
        if _sha(content) != listed[path]:
            raise PromotionError(f'The bundle\'s {path} is not the file its manifest lists.')
    return manifest, files


def _current(repo_path: str, path: str) -> Optional[bytes]:
    file = Path(repo_path) / path
    return file.read_bytes() if file.is_file() else None


def _sha_now(repo_path: str, path: str) -> Optional[str]:
    current = _current(repo_path, path)
    return None if current is None else _sha(current)


def _pipeline_folder_files(repo_path: str, pipeline_uuid: str) -> List[str]:
    folder = Path(repo_path) / 'pipelines' / pipeline_uuid
    if not folder.is_dir():
        return []
    found = []
    for root, folders, names in os.walk(folder):
        folders[:] = [f for f in folders if not f.startswith('.') and f != '__pycache__']
        for name in names:
            if not name.endswith('.pyc') and not is_partial_write(name):
                found.append(os.path.relpath(os.path.join(root, name), repo_path)
                             .replace(os.sep, '/'))
    return sorted(found)


def _also_used_by(repo_path: str, pipeline_uuid: str, changed: List[str]) -> Dict[str, List]:
    """Other pipelines of the target with one of these block files."""
    from mage_ai.data_preparation.models.pipeline import Pipeline

    wanted = {p for p in changed if not p.startswith('pipelines/')}
    if not wanted:
        return {}
    used: Dict[str, List[str]] = {}
    for uuid in Pipeline.get_all_pipelines(repo_path=repo_path):
        if uuid == pipeline_uuid:
            continue
        try:
            other = Pipeline.get(uuid, repo_path=repo_path)
            paths = set(pipeline_files(other))
        except Exception:
            continue
        for path in sorted(wanted & paths):
            used.setdefault(path, []).append(uuid)
    return used


def require_approval(repo_path: str) -> bool:
    try:
        metadata = yaml.safe_load((Path(repo_path) / 'metadata.yaml').read_text(
            encoding='utf-8')) or {}
    except Exception:
        return True
    settings = metadata.get('promotions') if isinstance(metadata, dict) else None
    if isinstance(settings, dict) and settings.get('require_approval') is False:
        return False
    return True


def receive(repo_path: str, bundle: bytes, received_by: str = 'unknown') -> Dict:
    """Keeps a proposed promotion with its diff; applies it at once when the project does not
    ask for approval."""
    manifest, files = _read_bundle(bundle)
    pipeline_uuid = manifest['pipeline_uuid']
    from mage_ai.shared.utils import clean_name

    if clean_name(pipeline_uuid) != pipeline_uuid:
        raise PromotionError(f'The bundle names no valid pipeline ({pipeline_uuid!r}).')
    removed = [p for p in _pipeline_folder_files(repo_path, pipeline_uuid) if p not in files]
    changes = []
    base = {}
    for path in sorted(set(files) | set(removed)):
        current = _current(repo_path, path)
        base[path] = None if current is None else _sha(current)
        if path in removed:
            kind = 'removed'
        elif current is None:
            kind = 'added'
        elif _sha(current) == manifest['files'][path]:
            kind = 'same'
        else:
            kind = 'changed'
        changes.append(dict(path=path, kind=kind))
    changed = [c['path'] for c in changes if c['kind'] in ('added', 'changed')]
    promotion_id = (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')
                    + '-' + secrets.token_hex(3))
    promotion = dict(
        id=promotion_id,
        pipeline_uuid=pipeline_uuid,
        status=PENDING,
        received_at=_now(),
        received_by=received_by,
        manifest={k: v for k, v in manifest.items() if k != 'files'},
        files=manifest['files'],
        changes=changes,
        diff_base=base,
        also_used_by=_also_used_by(repo_path, pipeline_uuid, changed),
    )
    with _locked(repo_path):
        folder = _folder(repo_path, promotion_id)
        folder.mkdir(parents=True)
        (folder / 'bundle.zip').write_bytes(bundle)
        _save(folder, promotion)
    if not require_approval(repo_path):
        return decide(repo_path, promotion_id, 'approve', 'no approval required (metadata.yaml)')
    return promotion


def _save(folder: Path, promotion: Dict) -> None:
    temporary = folder / 'promotion.json.tmp'
    temporary.write_text(json.dumps(promotion, indent=2), encoding='utf-8')
    os.replace(temporary, folder / 'promotion.json')


def load(repo_path: str, promotion_id: str) -> Dict:
    file = _folder(repo_path, promotion_id) / 'promotion.json'
    if not file.is_file():
        raise PromotionError(f'No promotion {promotion_id}.')
    return json.loads(file.read_text(encoding='utf-8'))


def list_promotions(repo_path: str, pipeline_uuid: Optional[str] = None) -> List[Dict]:
    base = _folder(repo_path)
    if not base.is_dir():
        return []
    found = []
    for folder in sorted(base.iterdir(), reverse=True):
        file = folder / 'promotion.json'
        if not file.is_file():
            continue
        try:
            promotion = json.loads(file.read_text(encoding='utf-8'))
        except ValueError:
            continue
        if pipeline_uuid and promotion.get('pipeline_uuid') != pipeline_uuid:
            continue
        found.append(promotion)
    return found


def diffs(repo_path: str, promotion: Dict) -> List[Dict]:
    """Each file's unified diff: the target's file now, and the bundle's."""
    folder = _folder(repo_path, promotion['id'])
    _, files = _read_bundle((folder / 'bundle.zip').read_bytes())
    found = []
    for change in promotion.get('changes') or []:
        if change['kind'] == 'same':
            continue
        path = change['path']
        before = _current(repo_path, path) or b''
        after = files.get(path, b'')
        try:
            lines = list(difflib.unified_diff(
                before.decode('utf-8').splitlines(keepends=True),
                after.decode('utf-8').splitlines(keepends=True),
                fromfile=f'{path} (now)', tofile=f'{path} (promoted)',
            ))
        except UnicodeDecodeError:
            lines = [f'{path}: a file that is not text ({len(before)} to {len(after)} bytes)\n']
        cut = len(lines) > MAX_DIFF_LINES
        found.append(dict(path=path, kind=change['kind'],
                          diff=''.join(lines[:MAX_DIFF_LINES]),
                          cut_lines=len(lines) - MAX_DIFF_LINES if cut else 0))
    return found


def _write(repo_path: str, path: str, content: Optional[bytes]) -> None:
    file = Path(repo_path) / path
    if content is None:
        if file.is_file():
            file.unlink()
        return
    file.parent.mkdir(parents=True, exist_ok=True)
    temporary = file.with_name(f'.{file.name}.promotion.tmp')
    temporary.write_bytes(content)
    os.replace(temporary, file)


def _reload(repo_path: str, pipeline_uuid: str) -> None:
    """The server's caches of the pipeline, after its files changed."""
    try:
        from mage_ai.cache.pipeline import PipelineCache
        from mage_ai.data_preparation.models.pipeline import Pipeline

        pipeline = Pipeline.get(pipeline_uuid, repo_path=repo_path)
        PipelineCache().update_model(pipeline, repo_path=repo_path)
    except Exception:
        pass


def _audit(action_id: str, promotion: Dict, actor: str) -> None:
    try:
        from mage_ai.orchestration import audit_log

        class Actor:
            id = None
            email = actor

        audit_log.record('update', 'promotions', object_id=promotion['id'],
                         parent='pipelines', parent_id=promotion['pipeline_uuid'],
                         user=Actor(), payload=dict(promotion=dict(decision=action_id)))
    except Exception:
        pass


def decide(repo_path: str, promotion_id: str, decision: str, actor: str,
           comment: str = '') -> Dict:
    """approve, reject or rollback; returns the promotion."""
    if decision not in ('approve', 'reject', 'rollback'):
        raise PromotionError('The decision is approve, reject or rollback.')
    with _locked(repo_path):
        promotion = load(repo_path, promotion_id)
        folder = _folder(repo_path, promotion_id)
        if decision == 'rollback':
            _rollback(repo_path, promotion, folder)
        else:
            if promotion['status'] != PENDING:
                raise PromotionError(
                    f'Promotion {promotion_id} is {promotion["status"]}, not pending.'
                )
            if decision == 'approve':
                _apply(repo_path, promotion, folder)
            else:
                promotion['status'] = REJECTED
        promotion.update({
            f'{"rolled_back" if decision == "rollback" else "decided"}_by': actor,
            f'{"rolled_back" if decision == "rollback" else "decided"}_at': _now(),
        })
        if comment:
            promotion.setdefault('comments', []).append(
                dict(by=actor, at=_now(), decision=decision, comment=comment))
        _save(folder, promotion)
    _reload(repo_path, promotion['pipeline_uuid'])
    _audit(decision, promotion, actor)
    return promotion


def _apply(repo_path: str, promotion: Dict, folder: Path) -> None:
    moved = [path for path, sha in (promotion.get('diff_base') or {}).items()
             if _sha_now(repo_path, path) != sha]
    if moved:
        raise PromotionError(
            'The target changed since this promotion was proposed: '
            + ', '.join(sorted(moved)[:10])
            + '. Propose it again to see the new diff.'
        )
    _, files = _read_bundle((folder / 'bundle.zip').read_bytes())
    paths = sorted(set(files) | {c['path'] for c in promotion['changes']
                                 if c['kind'] == 'removed'})
    before = io.BytesIO()
    absent = []
    with zipfile.ZipFile(before, 'w', zipfile.ZIP_DEFLATED) as archive:
        for path in paths:
            current = _current(repo_path, path)
            if current is None:
                absent.append(path)
            else:
                archive.writestr(path, current)
    (folder / 'before.zip').write_bytes(before.getvalue())
    promotion['absent_before'] = absent
    for path in paths:
        _write(repo_path, path, files.get(path))
    promotion['status'] = APPLIED
    promotion['applied_files'] = {path: _sha(content) for path, content in files.items()}
    # The order of application, which a roll back follows (ids are made to the second).
    promotion['applied_order'] = 1 + max(
        [p.get('applied_order') or 0 for p in list_promotions(repo_path)] or [0]
    )


def _rollback(repo_path: str, promotion: Dict, folder: Path) -> None:
    if promotion['status'] != APPLIED:
        raise PromotionError(f'Promotion {promotion["id"]} is {promotion["status"]}: only an '
                             'applied promotion rolls back.')
    newer = [p for p in list_promotions(repo_path, promotion['pipeline_uuid'])
             if p['status'] == APPLIED
             and (p.get('applied_order') or 0) > (promotion.get('applied_order') or 0)]
    if newer:
        raise PromotionError(
            f'Promotion {newer[-1]["id"]} of {promotion["pipeline_uuid"]} was applied after '
            'this one: roll that one back first.'
        )
    edited = [path for path, sha in (promotion.get('applied_files') or {}).items()
              if _sha_now(repo_path, path) != sha]
    if edited:
        raise PromotionError(
            'Files the promotion wrote were edited since: ' + ', '.join(sorted(edited)[:10])
            + '. Roll back by hand, or promote the version you want.'
        )
    with zipfile.ZipFile(folder / 'before.zip') as archive:
        for path in archive.namelist():
            _write(repo_path, path, archive.read(path))
    for path in promotion.get('absent_before') or []:
        _write(repo_path, path, None)
    promotion['status'] = ROLLED_BACK
