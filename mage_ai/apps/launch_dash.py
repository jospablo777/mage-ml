"""
Runs a Dash app file for MageML (data_apps.py): python -m mage_ai.apps.launch_dash app.py
PORT. The file is run as a module named mage_app, so its own `if __name__ == '__main__':
app.run()` does not start a second server; its Dash app (named app, or the only one) then
runs on 127.0.0.1:PORT. DASH_URL_BASE_PATHNAME, which Dash reads, gives its base path.
"""
import os
import runpy
import sys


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


def main(argv=None) -> None:
    source, port = (argv or sys.argv[1:])[:2]
    sys.path.insert(0, os.path.dirname(os.path.abspath(source)))
    namespace = runpy.run_path(source, run_name='mage_app')
    find_app(namespace).run(host='127.0.0.1', port=int(port), debug=False)


if __name__ == '__main__':
    main()
