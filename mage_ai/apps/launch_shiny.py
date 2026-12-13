"""
Runs a Shiny app for MageML (data_apps.py): python -m mage_ai.apps.launch_shiny APP_FILE
PORT. The app (an App object named app, or a Shiny Express file) runs with uvicorn on
127.0.0.1:PORT behind MageML's secret check (apps/gate.py).
"""
import os
import runpy
import sys
from pathlib import Path

from mage_ai.apps.gate import SecretGate, take_secret


def load(source: str):
    from shiny import App
    from shiny.express import is_express_app

    path = Path(source).resolve()
    if is_express_app(path.name, str(path.parent)):
        from shiny.express._run import wrap_express_app

        return wrap_express_app(path)
    namespace = runpy.run_path(str(path), run_name='mage_app')
    app = namespace.get('app')
    if isinstance(app, App):
        return app
    found = [value for value in namespace.values() if isinstance(value, App)]
    if len(found) != 1:
        raise SystemExit('The file defines no Shiny App named app (and not exactly one other '
                         f'Shiny App: {len(found)}).')
    return found[0]


def main(argv=None) -> None:
    source, port = (argv or sys.argv[1:])[:2]
    secret = take_secret()
    sys.path.insert(0, os.path.dirname(os.path.abspath(source)))
    app = load(source)
    import uvicorn

    uvicorn.run(SecretGate(app, secret) if secret else app, host='127.0.0.1', port=int(port),
                ws_max_size=16 * 1024 * 1024, log_level='info')


if __name__ == '__main__':
    main()
