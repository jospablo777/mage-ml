"""
A service on Spark (`engine: spark`) deployed with `mage service deploy` to Docker: the
image is the Spark stream export, the container joins the Compose network to reach Spark
Connect, its stream runs on Spark, and /healthz answers while the query runs.
"""
import json
import shutil
import subprocess
import textwrap
import urllib.request
import uuid

from kafka import KafkaConsumer
from typer.testing import CliRunner

from integration_tests.kafka.test_exported_stream import (  # noqa: F401 - fixtures
    consume,
    produce,
    stream_pipeline,
    topics,
)
from integration_tests.spark.test_spark_stream import compose_network, expected

PORT = 18766


def test_a_spark_service_deploys_to_docker_and_runs_its_stream(
    kafka_bootstrap, spark_remote, mage_project, stream_pipeline, topics,  # noqa: F811
):
    from mage_ai.cli.main import app
    from mage_ai.pipeline_services import definitions

    pipeline, _ = stream_pipeline
    name = f'spark-{uuid.uuid4().hex[:8]}'
    definitions.save_definition(mage_project, name, dict(pipelines=[pipeline.uuid],
                                                         engine='spark'))
    folder = definitions.service_path(mage_project, name)
    (folder / 'environments').mkdir(exist_ok=True)
    (folder / 'environments' / 'dev.yaml').write_text(textwrap.dedent(f'''
        target: docker
        port: {PORT}
        network: {compose_network(spark_remote)}
        variables:
          MAGE_SPARK_REMOTE: sc://spark:15002
          MAGE_SPARK_CHECKPOINT: /checkpoints/{uuid.uuid4().hex}
          MAGE_SPARK_PROGRESS_SECONDS: "1"
          KAFKA_BOOTSTRAP: kafka:9092
    '''))
    out = KafkaConsumer(topics[1], bootstrap_servers=kafka_bootstrap,
                        auto_offset_reset='earliest', enable_auto_commit=False, group_id=None)
    container = f'mage-{name}-dev'
    try:
        produce(kafka_bootstrap, topics[0], range(40))
        result = CliRunner().invoke(app, [
            'service', 'deploy', name, '--env', 'dev', '--project', mage_project,
            '--timeout', '300', '--skip-tests', 'no samples',
            '--allow-uncommitted', 'integration test',
        ])
        assert result.exit_code == 0, result.output
        assert 'on Spark at sc://spark:15002' in result.output, result.output
        messages = consume(out, len(expected(range(40))))
        assert sorted((m['id'], m['doubled']) for m in messages) == expected(range(40))
        with urllib.request.urlopen(f'http://127.0.0.1:{PORT}/healthz', timeout=10) as answer:
            health = json.loads(answer.read())
        assert health['status'] == 'ok'
    finally:
        out.close()
        image = subprocess.run(['docker', 'inspect', '-f', '{{.Config.Image}}', container],
                               capture_output=True, text=True).stdout.strip()
        for leftover in (container, f'{container}-previous'):
            subprocess.run(['docker', 'rm', '-f', leftover], capture_output=True)
        subprocess.run(['docker', 'volume', 'rm', '-f', f'{container}-data'],
                       capture_output=True)
        if image:
            subprocess.run(['docker', 'rmi', '-f', image], capture_output=True)
        shutil.rmtree(folder, ignore_errors=True)
