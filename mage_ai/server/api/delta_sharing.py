"""
The Delta Sharing protocol (github.com/delta-io/delta-sharing, PROTOCOL.md) over the shares
of shares.yaml (data_preparation/sharing.py), at /delta-sharing. Recipients authenticate
with their bearer token, not a MageML session; a token reads its own share only.

    GET  /delta-sharing/shares
    GET  /delta-sharing/shares/<share>
    GET  /delta-sharing/shares/<share>/schemas
    GET  /delta-sharing/shares/<share>/schemas/<schema>/tables
    GET  /delta-sharing/shares/<share>/all-tables
    HEAD /delta-sharing/shares/<share>/schemas/<schema>/tables/<table>
    GET  /delta-sharing/shares/<share>/schemas/<schema>/tables/<table>/version
    GET  /delta-sharing/shares/<share>/schemas/<schema>/tables/<table>/metadata
    POST /delta-sharing/shares/<share>/schemas/<schema>/tables/<table>/query
    GET  /delta-sharing/files/<signed token>     (the URLs query answers give)
"""
import json
from typing import Any, Dict, List, Optional

import tornado.web

from mage_ai.data_preparation import sharing
from mage_ai.data_preparation.sharing import SharingError

PREFIX = r'/delta-sharing'
CHUNK_BYTES = 1024 * 1024
MAX_RESULTS = 1000


class DeltaSharingHandler(tornado.web.RequestHandler):
    def set_default_headers(self):
        self.set_header('Cache-Control', 'no-store')

    def _repo(self) -> str:
        from mage_ai.settings.repo import get_repo_path

        return get_repo_path()

    def _fail(self, error: SharingError) -> None:
        self.set_status(error.status)
        self.set_header('Content-Type', 'application/json; charset=utf-8')
        self.finish(json.dumps(dict(errorCode=error.code, message=str(error))))

    def _json(self, value: Any, version: Optional[int] = None) -> None:
        self.set_header('Content-Type', 'application/json; charset=utf-8')
        if version is not None:
            self.set_header('Delta-Table-Version', str(version))
        self.finish(json.dumps(value))

    def _ndjson(self, lines: List[Dict], version: int) -> None:
        self.set_header('Content-Type', 'application/x-ndjson; charset=utf-8')
        self.set_header('Delta-Table-Version', str(version))
        self.finish(''.join(json.dumps(line) + '\n' for line in lines))

    def _recipient(self, share_name: Optional[str]) -> Dict:
        found = sharing.recipient_of(self._repo(), self.request.headers.get('Authorization'))
        # Another share's name answers as a missing share: names are not confirmed.
        if share_name is not None and found['share'] != share_name:
            raise sharing.not_found(f'No share {share_name}.')
        return found

    def _page(self, items: List[Dict]) -> Dict:
        try:
            size = int(self.get_argument('maxResults', MAX_RESULTS))
            start = int(self.get_argument('pageToken', 0) or 0)
        except ValueError:
            raise SharingError('maxResults and pageToken are whole numbers.')
        if size < 0 or start < 0:
            raise SharingError('maxResults and pageToken are not negative.')
        size = min(size or MAX_RESULTS, MAX_RESULTS)
        page = dict(items=items[start:start + size])
        if start + size < len(items):
            page['nextPageToken'] = str(start + size)
        return page

    def _base_url(self) -> str:
        path = self.request.path
        prefix = path[:path.index('/delta-sharing') + len('/delta-sharing')]
        return f'{self.request.protocol}://{self.request.host}{prefix}'


class SharesHandler(DeltaSharingHandler):
    def get(self, share_name: Optional[str] = None, part: Optional[str] = None,
            schema: Optional[str] = None):
        try:
            found = self._recipient(share_name)
            repo = self._repo()
            listed = sharing.share(repo, found['share'])
            share_id = sharing.share_id(repo, listed['name'])
            if share_name is None:
                return self._json(self._page([dict(name=listed['name'], id=share_id)]))
            if part is None:
                return self._json(dict(share=dict(name=listed['name'], id=share_id)))

            def table_item(entry):
                return dict(name=entry['name'], schema=entry['schema'], share=listed['name'],
                            shareId=share_id, id=sharing.table_id(repo, listed['name'], entry))

            if part == 'schemas' and schema is None:
                schemas = sorted({t['schema'] for t in listed['tables']})
                return self._json(self._page([dict(name=s, share=listed['name'])
                                              for s in schemas]))
            if part == 'schemas':
                tables = [t for t in listed['tables'] if t['schema'] == schema]
                if not tables:
                    raise sharing.not_found(f'No schema {schema} in share {listed["name"]}.')
                return self._json(self._page([table_item(t) for t in tables]))
            if part == 'all-tables':
                return self._json(self._page([table_item(t) for t in listed['tables']]))
            raise sharing.not_found('No such resource.')
        except SharingError as error:
            self._fail(error)


class TableHandler(DeltaSharingHandler):
    def _entry(self, share_name: str, schema: str, table: str) -> Dict:
        found = self._recipient(share_name)
        return sharing.table(self._repo(), found['share'], schema, table)

    def head(self, share_name: str, schema: str, table: str, action: Optional[str] = None):
        try:
            entry = self._entry(share_name, schema, table)
            _dataset, version, _path = sharing.published(self._repo(), entry)
            self.set_header('Delta-Table-Version', str(version))
            self.finish()
        except SharingError as error:
            self.set_status(error.status)
            self.finish()

    def get(self, share_name: str, schema: str, table: str, action: Optional[str] = None):
        try:
            entry = self._entry(share_name, schema, table)
            repo = self._repo()
            if action == 'version':
                _dataset, version, _path = sharing.published(repo, entry)
                self.set_header('Delta-Table-Version', str(version))
                return self.finish()
            if action == 'metadata':
                version, meta = sharing.metadata(repo, share_name, entry)
                return self._ndjson([dict(protocol=dict(minReaderVersion=1)),
                                     dict(metaData=meta)], version)
            if action in (None, ''):
                _dataset, version, _path = sharing.published(repo, entry)
                self.set_header('Delta-Table-Version', str(version))
                return self.finish()
            raise sharing.not_found('No such resource.')
        except SharingError as error:
            self._fail(error)

    def post(self, share_name: str, schema: str, table: str, action: Optional[str] = None):
        try:
            if action != 'query':
                raise sharing.not_found('No such resource.')
            entry = self._entry(share_name, schema, table)
            try:
                body = json.loads(self.request.body or b'{}')
            except ValueError:
                raise SharingError('The body is not JSON.')
            if not isinstance(body, dict):
                raise SharingError('The body is a JSON object.')
            repo = self._repo()
            version, meta = sharing.metadata(repo, share_name, entry)
            for key in ('startingVersion', 'endingVersion', 'timestamp',
                        'startingTimestamp'):
                if body.get(key) is not None:
                    raise SharingError(f'{key}: only the latest version is shared.',
                                       'INVALID_PARAMETER_VALUE', 400)
            wanted = body.get('version')
            if wanted is not None and wanted != version:
                raise SharingError(f'Version {wanted}: only the latest version, {version}, '
                                   'is shared.')
            limit = body.get('limitHint')
            if limit is not None and (not isinstance(limit, int) or limit < 0):
                raise SharingError('limitHint is a whole number.')
            lines = [dict(protocol=dict(minReaderVersion=1)), dict(metaData=meta)]
            if limit != 0:
                lines.append(dict(file=sharing.file_action(repo, share_name, entry,
                                                           self._base_url(), version)))
            self._ndjson(lines, version)
        except SharingError as error:
            self._fail(error)


class FileHandler(DeltaSharingHandler):
    """A shared file, by the signed URL a query answered: no bearer token (clients fetch
    these URLs as they fetch cloud storage ones), the signature and expiry instead."""

    async def get(self, token: str):
        import os

        try:
            claims = sharing.verify(self._repo(), token)
            path = claims.get('path')
            if not path or not os.path.isfile(path) or os.path.getsize(path) != claims['size']:
                raise SharingError('The file changed since the query; query the table again.',
                                   'RESOURCE_DOES_NOT_EXIST', 404)
        except SharingError as error:
            return self._fail(error)
        size = claims['size']
        start, end = 0, size - 1
        requested = self.request.headers.get('Range')
        if requested and requested.startswith('bytes='):
            try:
                first, _, last = requested[6:].split(',')[0].partition('-')
                if first:
                    start = int(first)
                    end = int(last) if last else size - 1
                else:
                    start = max(0, size - int(last))
                end = min(end, size - 1)
                if start > end:
                    raise ValueError
            except ValueError:
                self.set_status(416)
                self.set_header('Content-Range', f'bytes */{size}')
                return self.finish()
            self.set_status(206)
            self.set_header('Content-Range', f'bytes {start}-{end}/{size}')
        self.set_header('Content-Type', 'application/octet-stream')
        self.set_header('Accept-Ranges', 'bytes')
        self.set_header('Content-Length', str(end - start + 1))
        with open(path, 'rb') as file:
            file.seek(start)
            remaining = end - start + 1
            while remaining > 0:
                chunk = file.read(min(CHUNK_BYTES, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
                self.write(chunk)
                await self.flush()
        self.finish()

    def head(self, token: str):
        import os

        try:
            claims = sharing.verify(self._repo(), token)
            if not os.path.isfile(claims.get('path') or ''):
                raise sharing.not_found('The file is gone; query the table again.')
        except SharingError as error:
            self.set_status(error.status)
            return self.finish()
        self.set_header('Content-Length', str(claims['size']))
        self.set_header('Accept-Ranges', 'bytes')
        self.set_header('Content-Type', 'application/octet-stream')
        self.finish()


def routes() -> List:
    name = r'[A-Za-z][A-Za-z0-9_\-]{0,127}'
    return [
        (rf'{PREFIX}/shares/?', SharesHandler),
        (rf'{PREFIX}/shares/(?P<share_name>{name})/?', SharesHandler),
        (rf'{PREFIX}/shares/(?P<share_name>{name})/(?P<part>schemas|all-tables)/?',
         SharesHandler),
        (rf'{PREFIX}/shares/(?P<share_name>{name})/(?P<part>schemas)/(?P<schema>{name})'
         r'/tables/?', SharesHandler),
        (rf'{PREFIX}/shares/(?P<share_name>{name})/schemas/(?P<schema>{name})/tables/'
         rf'(?P<table>{name})(?:/(?P<action>version|metadata|query))?/?', TableHandler),
        (rf'{PREFIX}/files/(?P<token>[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+)', FileHandler),
    ]
