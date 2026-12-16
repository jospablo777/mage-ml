"""
Every Feast server endpoint the mageml-apis skill lists (references/feast-endpoints.md):
the lists match what the servers serve, and each route, gRPC method and Flight API answers
as Feast itself does, except the quirks the skill names. Then the skill's recipes
(references/feast.md) run as written: training rows over Arrow Flight and the registry's
feature types.
"""
import datetime as dt
import json
import os
import re
import textwrap
from pathlib import Path
from urllib.parse import urlparse

import pandas as pd
import pytest
import requests

from integration_tests.services.feast import dataset

SKILL = Path(__file__).resolve().parents[2] / '.agents' / 'skills' / 'mageml-apis' / 'references'
ENDPOINTS = (SKILL / 'feast-endpoints.md').read_text()
# Routes the test service adds to Feast's feature server (services/feast/entrypoint.py).
HARNESS_ROUTES = {('POST', '/get-historical-features'), ('POST', '/push/typed'),
                  ('GET', '/registry')}
# Served, but left out of the feature server's OpenAPI document.
HIDDEN_ROUTES = {('POST', '/retrieve-online-documents')}
QUIRKS = {
    ('POST', '/search'): 500,
    ('POST', '/retrieve-online-documents'): 500,
    ('POST', '/materialize'): 500,
    ('DELETE', '/permissions/{name}'): 500,
    ('GET', '/saved_datasets/data/{name}'): 500,
}


def section(title):
    start = ENDPOINTS.index(title)
    end = ENDPOINTS.find('\n## ', start + 1)
    return ENDPOINTS[start:end if end > 0 else None]


def routes(title):
    return sorted(set(re.findall(r'^\| (GET|POST|PUT|PATCH|DELETE) \| `([^`]+)` \|',
                                 section(title), re.M)))


FEATURE = routes('## Feature server')
REGISTRY = routes('## Registry server REST')
GRPC = re.findall(r'`([A-Z][A-Za-z]+)`', section('## Registry server gRPC'))
FLIGHT = re.findall(r'\| `do_(?:get|put)` \| `([a-z_]+)` \|', section('## Offline server'))


def host(feast_url):
    return urlparse(feast_url).hostname


@pytest.fixture
def registry_url(feast_url):
    url = os.getenv('MAGE_TEST_FEAST_REGISTRY_URL', f'http://{host(feast_url)}:16572')
    return url.rstrip('/') + '/api/v1'


@pytest.fixture
def offline_url(feast_url):
    return os.getenv('MAGE_TEST_FEAST_OFFLINE_URL', f'grpc+tcp://{host(feast_url)}:18815')


def served(base, spec):
    paths = requests.get(base + spec, timeout=30).json()['paths']
    return sorted({(m.upper(), p) for p, ops in paths.items() for m in ops})


def answer(method, url, path, params=None):
    response = requests.request(method, url + re.sub(r'\{[a-z_]+\}', 'x', path),
                                params=params, timeout=60,
                                json={} if method in ('POST', 'PUT', 'PATCH') else None)
    if (method, path) in QUIRKS:
        assert response.status_code == QUIRKS[(method, path)], response.text[:200]
        return
    if path.startswith('/monitoring'):
        # Parameters are checked first (422); then monitoring, off here, answers 503.
        assert response.status_code in (422, 503), response.text[:200]
        return
    assert response.status_code < 500, f'{method} {path}: {response.text[:200]}'
    # FastAPI's own answers for a path or method it does not route.
    assert response.status_code != 405, f'{method} {path} is not routed'
    assert not (response.status_code == 404 and response.json() == {'detail': 'Not Found'}), (
        f'{method} {path} is not routed'
    )


def test_the_lists_are_what_the_servers_serve(feast_url, registry_url):
    served_feature = (set(served(feast_url, '/openapi.json')) - HARNESS_ROUTES) | HIDDEN_ROUTES
    assert served_feature == set(FEATURE), 'regenerate references/feast-endpoints.md'
    assert set(served(registry_url, '/openapi.json')) == set(REGISTRY), (
        'regenerate references/feast-endpoints.md'
    )
    assert len(GRPC) == 55 and len(FLIGHT) == 8


@pytest.mark.parametrize('method,path', FEATURE)
def test_the_feature_server_route_answers(feast_url, method, path):
    answer(method, feast_url, path)


@pytest.mark.parametrize('method,path', REGISTRY)
def test_the_registry_route_answers(registry_url, method, path):
    answer(method, registry_url, path, params={'project': 'mage_it'})


def test_every_registry_grpc_method_is_served(feast_url):
    """
    Reads get an empty request. Writes get bytes that are not a message, so the server
    routes the call and refuses it before any change: an empty Apply request is stored as
    an object without a name, which breaks readers of the registry.
    """
    grpc = pytest.importorskip('grpc')
    target = os.getenv('MAGE_TEST_FEAST_REGISTRY_GRPC', f'{host(feast_url)}:16570')
    channel = grpc.insecure_channel(target)
    writes = ('Apply', 'Delete', 'Update', 'Commit', 'Refresh', 'Create')
    unparsable = b'\x0a\xff'   # field 1, 255 bytes long, then nothing

    unserved = []
    for method in GRPC:
        stub = channel.unary_unary(f'/feast.registry.RegistryServer/{method}',
                                   request_serializer=lambda raw: raw,
                                   response_deserializer=lambda raw: raw)
        try:
            stub(unparsable if method.startswith(writes) else b'', timeout=60)
        except grpc.RpcError as error:
            if error.code() in (grpc.StatusCode.UNIMPLEMENTED, grpc.StatusCode.UNAVAILABLE):
                unserved.append((method, error.code().name))
    assert unserved == [], 'every method of the registry server must be served'


def test_every_offline_flight_api_is_handled(offline_url):
    import pyarrow as pa
    import pyarrow.flight as flight

    client = flight.connect(offline_url)
    empty = pa.table({'x': pa.array([], pa.int64())})

    def run(api):
        descriptor = flight.FlightDescriptor.for_command(json.dumps({'api': api}))
        writer, _ = client.do_put(descriptor, empty.schema)
        writer.write_table(empty)
        writer.close()
        ticket = client.get_flight_info(descriptor).endpoints[0].ticket
        client.do_get(ticket).read_all()

    for api in FLIGHT:
        with pytest.raises(Exception) as caught:
            run(api)
        # Each API refuses the call for its missing parameters, not as unknown.
        assert not isinstance(caught.value, NotImplementedError) \
            and 'NotImplementedError' not in str(caught.value), api
    with pytest.raises(Exception, match='NotImplementedError'):
        run('no_such_api')


def python_blocks():
    return [textwrap.dedent(body) for _, body in re.findall(
        r'^( *)```python\n(.*?)^\1```', (SKILL / 'feast.md').read_text(), re.S | re.M,
    )]


def test_training_rows_come_point_in_time_over_flight(offline_url):
    namespace = {'data_loader': lambda f: f}
    exec(python_blocks()[0], namespace)
    when = dt.datetime(2024, 1, 1, 5, tzinfo=dt.timezone.utc)
    labels = pd.DataFrame({'driver_id': [1001, 1002], 'event_timestamp': [when, when]})

    rows = namespace['load_training_rows'](labels, feast_offline_url=offline_url)

    for driver in (1001, 1002):
        row = rows[rows['driver_id'] == driver].iloc[0]
        expected = dataset.value_at(driver, when)
        assert row['avg_daily_trips'] == expected['avg_daily_trips'], 'exact above 2**53'
        assert row['conv_rate'] == pytest.approx(expected['conv_rate'])


def test_the_registry_recipe_reads_feature_types(registry_url):
    code = python_blocks()[1].replace("'http://feast:6572/api/v1'", repr(registry_url))

    exec(code, {'requests': requests})
