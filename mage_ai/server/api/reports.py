"""
GET /reports/<name>/<render id or latest>: a report's rendered HTML (mage_ai/apps/reports.py)
to a signed-in user whose role the report allows.

The HTML runs its author's scripts (charts, widgets). It is served sandboxed (CSP sandbox
without allow-same-origin): the page gets an origin of its own, so its scripts cannot use
the reader's session to call this server's API or read its pages.

The session cookie is SameSite=Strict, so the browser leaves it out when a reader opens the
link from an email or another site. Without a signed-in user the first answer reloads the
page from this origin, which sends the cookie; only when that also has none does the reader
go to the sign-in page, which brings them back here.
"""
from urllib.parse import quote

import tornado.web

from mage_ai.settings import REQUIRE_USER_AUTHENTICATION

CHUNK_BYTES = 1024 * 1024
SANDBOX = ('sandbox allow-scripts allow-popups allow-popups-to-escape-sandbox '
           'allow-downloads allow-modals')
CHECKED = 'signed_in_checked'


class ReportPageHandler(tornado.web.RequestHandler):
    def _page(self, code: int, title: str, text: str, refresh: str = None) -> None:
        import html

        self.set_status(code)
        self.set_header('Content-Type', 'text/html; charset=utf-8')
        self.set_header('Cache-Control', 'no-store')
        meta = f'<meta http-equiv="refresh" content="0;url={html.escape(refresh)}">' \
            if refresh else ''
        self.finish(
            f'<!DOCTYPE html><html><head><meta charset="utf-8">{meta}'
            f'<title>{html.escape(title)}</title></head><body style="font-family: sans-serif;'
            f' margin: 48px"><h1>{html.escape(title)}</h1><p>{html.escape(text)}</p>'
            '</body></html>'
        )

    def _sign_in(self) -> None:
        path = self.request.path
        if not self.get_argument(CHECKED, None):
            return self._page(401, 'Opening the report', 'Checking that you are signed in.',
                              refresh=f'{path}?{CHECKED}=1')
        prefix = path[:path.rindex('/reports/')]
        self.redirect(f'{prefix}/sign-in?redirect_url={quote(path, safe="")}')

    async def get(self, name: str, render_id: str):
        from mage_ai.apps import reports
        from mage_ai.settings.repo import get_repo_path

        user = None
        if REQUIRE_USER_AUTHENTICATION:
            from mage_ai.api.middleware import user_from_cookie

            try:
                user = user_from_cookie(self.request.headers.get('Cookie', ''))
            except Exception:
                user = None
            if user is None:
                return self._sign_in()

        repo = get_repo_path(user=user)
        try:
            report = reports.load(repo, name)
            if not reports.may_read(user, report):
                raise reports.ReportError(f'No report {name}.')
            path = reports.render_file(repo, name, render_id)
        except reports.ReportError as error:
            # The same answer for a report the reader may not see as for a missing one.
            text = str(error) if 'no successful render' in str(error) else \
                f'No report {name} with a render {render_id} you can read.'
            return self._page(404, 'Report not found', text)

        self.set_header('Content-Type', 'text/html; charset=utf-8')
        self.set_header('Content-Security-Policy', SANDBOX)
        self.set_header('X-Content-Type-Options', 'nosniff')
        self.set_header('Referrer-Policy', 'no-referrer')
        self.set_header('Cache-Control', 'private, no-cache')
        with open(path, 'rb') as file:
            while True:
                chunk = file.read(CHUNK_BYTES)
                if not chunk:
                    break
                self.write(chunk)
                await self.flush()
        self.finish()
