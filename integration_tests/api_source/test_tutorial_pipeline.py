"""
docs/guides/api-json-to-postgres.mdx as a test: the orders a local JSON API answers, loaded
into PostgreSQL by a data integration pipeline Mage runs, both ends on the engine.
"""
import http.server
import json
import subprocess
import textwrap
import threading
import uuid

from integration_tests.postgres.test_integrations import (
    connection_config,
    singer_binary,
)


def orders():
    return [
        {'id': i, 'customer': f'c{i % 50}', 'amount': round(i * 1.25, 2), 'paid': i % 3 != 0,
         'items': [{'sku': f'sku-{i % 7}', 'quantity': i % 4 + 1}],
         'shipped_at': f'2026-01-{i % 28 + 1:02d}T10:00:00Z' if i % 5 else None}
        for i in range(1, 1001)
    ]


class Api(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({'data': {'orders': orders(), 'count': 1000}}).encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def test_the_tutorial_pipeline_loads_the_api(mage_project, postgres_settings, schema, pg,
                                             monkeypatch):
    from integration_tests.mage_runner import run_integration_pipeline
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Api)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        monkeypatch.setenv('MAGE_ENGINE_PATH', str(singer_binary()))
        source = dict(url=f'http://127.0.0.1:{server.server_address[1]}/orders.json',
                      response_parser='data.orders')
        found = subprocess.run([str(singer_binary()), 'singer', 'source', 'api',
                                '--config_json', json.dumps(source), '--discover'],
                               capture_output=True, text=True, timeout=120, check=True)
        catalog = json.loads(found.stdout[found.stdout.index('{'):found.stdout.rindex('}') + 1])
        [stream] = catalog['streams']
        assert {k: v['type'][1] for k, v in stream['schema']['properties'].items()} == {
            'id': 'integer', 'customer': 'string', 'amount': 'number', 'paid': 'boolean',
            'items': 'array', 'shipped_at': 'string'}
        stream['destination_table'] = 'orders'
        for metadata in stream['metadata']:
            metadata['metadata']['selected'] = True
        name = f'tutorial_{uuid.uuid4().hex[:8]}'
        pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION,
                                   repo_path=mage_project)
        with open(pipeline.catalog_config_path, 'w') as file:
            json.dump(dict(catalog=catalog), file)

        def block(kind, connector, settings):
            created = Block.create(f'{name}_{kind}', 'data_loader' if kind == 'source'
                                   else 'data_exporter', mage_project, language='yaml')
            with open(created.file_path, 'w') as file:
                file.write(f'{kind}: {connector}\nconfig:\n' + textwrap.indent(
                    '\n'.join(f'{k}: {json.dumps(v)}' for k, v in settings.items()), '  ')
                    + '\n')
            return created

        loader = block('source', 'api', source)
        exporter = block('destination', 'postgresql',
                         connection_config(postgres_settings, schema, table='orders'))
        pipeline.add_block(loader)
        pipeline.add_block(exporter, upstream_block_uuids=[loader.uuid])

        run_integration_pipeline(pipeline.uuid)
    finally:
        server.shutdown()

    with pg.cursor() as cursor:
        cursor.execute(f'SELECT COUNT(*), SUM(amount), COUNT(*) FILTER (WHERE paid), '
                       f'COUNT(shipped_at) FROM {schema}.orders')
        count, amount, paid, shipped = cursor.fetchone()
        # An array is text in PostgreSQL's array format, each item its JSON.
        cursor.execute(f'SELECT (items::text[])[1]::jsonb FROM {schema}.orders WHERE id = 1')
        [first] = cursor.fetchone()
    assert (count, paid, shipped) == (1000, 667, 800)
    assert float(amount) == 625625.0
    assert first == {'sku': 'sku-1', 'quantity': 2}
