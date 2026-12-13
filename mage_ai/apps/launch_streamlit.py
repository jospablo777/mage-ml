"""
Runs a Streamlit app for MageML (data_apps.py): python -m mage_ai.apps.launch_streamlit
APP_FILE [streamlit run options]. As `streamlit run`, with MageML's secret checked on every
request and websocket (apps/gate.py), on Streamlit's Starlette server and on its Tornado
server (Streamlit before Starlette).
"""
import sys

from mage_ai.apps.gate import REFUSAL, SecretGate, allowed, take_secret


def _gate_starlette(secret: str) -> None:
    try:
        from starlette.middleware import Middleware
        from streamlit.web.server.starlette import starlette_app
    except ImportError:
        return
    original = starlette_app.create_streamlit_middleware

    def with_gate():
        return [Middleware(SecretGate, secret=secret), *original()]

    starlette_app.create_streamlit_middleware = with_gate


def _gate_tornado(secret: str) -> None:
    import tornado.web

    from mage_ai.apps.gate import HEADER

    class Refused(tornado.web.RequestHandler):
        def prepare(self):
            self.set_status(403)
            self.finish(REFUSAL)

    find_handler = tornado.web.Application.find_handler

    def gated(self, request, **kwargs):
        if not allowed(request.headers.get(HEADER, ''), secret):
            return self.get_handler_delegate(request, Refused)
        return find_handler(self, request, **kwargs)

    tornado.web.Application.find_handler = gated


def main(argv=None) -> None:
    secret = take_secret()
    if secret:
        _gate_starlette(secret)
        _gate_tornado(secret)
    from streamlit.web import cli

    sys.argv = ['streamlit', 'run', *(argv if argv is not None else sys.argv[1:])]
    sys.exit(cli.main())


if __name__ == '__main__':
    main()
