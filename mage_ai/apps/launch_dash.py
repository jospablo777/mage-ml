"""
Runs a Dash app file for MageML (data_apps.py): python -m mage_ai.apps.launch_dash app.py
PORT. The file is run as a module named mage_app, so its own `if __name__ == '__main__':
app.run()` does not start a second server; its Dash app (named app, or the only one) then
runs on 127.0.0.1:PORT. DASH_URL_BASE_PATHNAME, which Dash reads, gives its base path.
Requests without MageML's secret get 403 (apps/gate.py).
"""
import os
import runpy
import sys

from mage_ai.apps.gate import HEADER, REFUSAL, allowed, take_secret


def find_app(namespace: dict):
    from dash import Dash

    app = namespace.get('app')
    if isinstance(app, Dash):
        return app
    found = [value for value in namespace.values() if isinstance(value, Dash)]
    if len(found) != 1:
        raise SystemExit('The file defines no Dash app named app (and not exactly one '
                         f'other Dash app: {len(found)}).')
    return found[0]


def gate(server, secret: str) -> None:
    """The Flask server answers 403 to a request without the secret, before the app's own
    request hooks."""
    from flask import request

    def check():
        if not allowed(request.headers.get(HEADER, ''), secret):
            return REFUSAL, 403, {'Content-Type': 'text/plain'}
        return None

    server.before_request_funcs.setdefault(None, []).insert(0, check)


def main(argv=None) -> None:
    source, port = (argv or sys.argv[1:])[:2]
    secret = take_secret()
    sys.path.insert(0, os.path.dirname(os.path.abspath(source)))
    namespace = runpy.run_path(source, run_name='mage_app')
    app = find_app(namespace)
    if secret:
        gate(app.server, secret)
    app.run(host='127.0.0.1', port=int(port), debug=False)


if __name__ == '__main__':
    main()
