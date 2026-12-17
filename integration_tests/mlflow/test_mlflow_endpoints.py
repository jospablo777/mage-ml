"""
Every MLflow server endpoint the mageml-apis skill lists (references/mlflow-endpoints.md):
the list is the installed MLflow's own route table, and each route answers on the test
server as MLflow itself does, not with a router's 404 or 405, or a crash, except the quirks
the skill names.
"""
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
import requests

ENDPOINTS = Path(__file__).resolve().parents[2] / '.agents' / 'skills' / 'mageml-apis' \
    / 'references' / 'mlflow-endpoints.md'

# What MLflow 3.17.0 answers to a call with placeholder ids and an empty body, where that is
# not its usual JSON error; references/mlflow.md lists them.
QUIRKS = {
    ('POST', '/api/2.0/mlflow/traces'): 500,              # int('') on an empty body
    ('GET', '/graphql'): 500,                             # no query
    ('POST', '/graphql'): 500,
    ('GET', '/api/2.0/mlflow/get-online-trace-details'): 404,   # Databricks only
    ('GET', '/api/2.0/mlflow/unified-traces'): 404,
    ('POST', '/api/2.0mlflow/experiments/search-datasets'): 404,  # registered without a /
    ('GET', '/get-artifact'): 400,                        # Flask's HTML 400, no path
    ('GET', '/model-versions/get-artifact'): 400,
}
OFF_HERE = {
    'workspaces': 503,                  # MLFLOW_ENABLE_WORKSPACES is off
    '/mlflow-artifacts/presigned/': 501,   # needs a cloud artifact store
}


def listed():
    rows = re.findall(r'^\| (GET|POST|PUT|PATCH|DELETE) \| `([^`]+)` \|$',
                      ENDPOINTS.read_text(), re.M)
    return sorted(set(rows))


ROUTES = r"""
import json
import re

from mlflow.server import app
from mlflow.server.fastapi_app import create_fastapi_app

rows = set()


def add(methods, path):
    skipped = ('/', '/static/<path:filename>')
    if 'ajax-api' in path or path.startswith(('/build', '/static-files')) or path in skipped:
        return
    path = re.sub(r'<(?:[a-z]+:)?([a-z_]+)>', r'{\1}', path).replace(':path}', '}')
    rows.update((m, path) for m in methods if m not in ('HEAD', 'OPTIONS'))


for rule in app.url_map.iter_rules():
    add(rule.methods, str(rule.rule))


def walk(routes, prefix=''):
    for route in routes:
        included = getattr(route, 'include_context', None)
        if included is not None:
            walk(included.included_router.routes, prefix + (included.prefix or ''))
        elif getattr(route, 'methods', None) and getattr(route, 'path', None) is not None:
            add(route.methods, prefix + route.path)


walk(create_fastapi_app().routes)
print(json.dumps(sorted(rows)))
"""


def installed():
    """
    The routes of the installed MLflow, as the reference writes them. In a new interpreter:
    with uvicorn imported, as under pytest, MLflow thinks it is a server and needs flask_cors.
    mlflow-skinny, which MageML installs, has no server: then the full package of the same
    version is read, through uv.
    """
    import mlflow

    env = dict(os.environ, MLFLOW_DISABLE_AGENT_HINT='1')
    result = subprocess.run([sys.executable, '-c', ROUTES], capture_output=True, text=True,
                            env=env, timeout=120)
    if result.returncode != 0 and 'No module named' in result.stderr:
        result = subprocess.run(
            ['uv', 'run', '--isolated', '--no-project', '--with',
             f'mlflow=={mlflow.__version__}', 'python', '-c', ROUTES],
            capture_output=True, text=True, env=env, timeout=900,
        )
    assert result.returncode == 0, result.stderr[-2000:]
    return [tuple(row) for row in json.loads(result.stdout.splitlines()[-1])]


def gateway(path):
    return re.match(r'/gateway/|/api/[23]\.0/mlflow/gateway/', path) is not None


# The LLM gateway's routes, which the reference counts but does not list (their paths name
# LLM vendors); written from the route table with the reference, checked against it below.
GATEWAY = Path(__file__).with_name('gateway_routes.json')


def gateway_routes():
    return [tuple(row) for row in json.loads(GATEWAY.read_text())]


def test_the_list_is_the_installed_servers_routes():
    pytest.importorskip('mlflow')
    routes = installed()
    others = {row for row in routes if not gateway(row[1])}
    missing = sorted(others - set(listed()))
    extra = sorted(set(listed()) - others)

    assert (missing, extra) == ([], []), (
        'MLflow changed: regenerate references/mlflow-endpoints.md from its route tables'
    )
    counted = int(re.search(r'^## LLM gateway \((\d+)\)', ENDPOINTS.read_text(), re.M)[1])
    assert len(routes) - len(others) == counted, 'the gateway count in the reference'
    assert sorted(row for row in routes if gateway(row[1])) == sorted(gateway_routes()), (
        'MLflow changed: write gateway_routes.json again'
    )


@pytest.mark.parametrize('method,path', listed() + gateway_routes())
def test_the_endpoint_answers_as_mlflow(mlflow_url, method, path):
    url = mlflow_url + re.sub(r'\{[a-z_]+\}', 'x', path)
    body = {} if method in ('POST', 'PUT', 'PATCH') else None

    response = requests.request(method, url, json=body, timeout=60)

    if (method, path) in QUIRKS:
        assert response.status_code == QUIRKS[(method, path)]
        return
    for part, status in OFF_HERE.items():
        if part in path:
            assert response.status_code == status, response.text[:200]
            return
    assert response.status_code < 500, f'{method} {path}: {response.text[:200]}'
    assert response.status_code != 405, f'{method} {path} is not routed'
    if response.status_code >= 400:
        error = response.json()
        # MLflow's errors carry an error_code; its FastAPI routes answer {"detail": ...}.
        detail = error.get('detail') if isinstance(error, dict) else None
        assert 'error_code' in error or detail, (
            f'{method} {path} answered {response.status_code} without an MLflow error: '
            f'{response.text[:200]}'
        )
