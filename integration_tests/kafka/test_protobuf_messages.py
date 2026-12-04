"""
Protobuf messages on the engine: a Kafka source with Mage's PROTOBUF serde and a
schema_classpath runs on the engine, which decodes each message with the descriptors the
export took from the class, and the blocks get what MageML's source gives them,
MessageToDict's JSON.
"""
import json
import os
import subprocess
import sys
import textwrap
import uuid
from pathlib import Path

from kafka import KafkaProducer

from integration_tests.exported_services import stream_service_binary
from integration_tests.kafka.test_exported_stream import consume
from integration_tests.kafka.test_stream_conformance import (  # noqa: F401 (fixture)
    out_consumer,
    topics,
)
from integration_tests.kafka.test_trigger_run import RUN

# shop.Order as protoc would generate it, built from its descriptor so the test needs no
# protoc: scalars of each JSON form, an enum, a well-known type from another file, a
# repeated nested message and a map.
ORDER_MODULE = '''
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory, timestamp_pb2

F = descriptor_pb2.FieldDescriptorProto
FILE = descriptor_pb2.FileDescriptorProto(
    name='shop/order.proto', package='shop', syntax='proto3',
    dependency=['google/protobuf/timestamp.proto'],
)
status = FILE.enum_type.add(name='Status')
status.value.add(name='NEW', number=0)
status.value.add(name='PAID', number=1)
order = FILE.message_type.add(name='Order')
line = order.nested_type.add(name='Line')
line.field.add(name='sku', number=1, type=F.TYPE_STRING, label=F.LABEL_OPTIONAL)
line.field.add(name='quantity', number=2, type=F.TYPE_INT32, label=F.LABEL_OPTIONAL)
entry = order.nested_type.add(name='AttrsEntry')
entry.options.map_entry = True
entry.field.add(name='key', number=1, type=F.TYPE_STRING, label=F.LABEL_OPTIONAL)
entry.field.add(name='value', number=2, type=F.TYPE_INT32, label=F.LABEL_OPTIONAL)
for name, number, kind, label, type_name in (
    ('order_id', 1, F.TYPE_STRING, F.LABEL_OPTIONAL, None),
    ('amount_cents', 2, F.TYPE_INT64, F.LABEL_OPTIONAL, None),
    ('status', 3, F.TYPE_ENUM, F.LABEL_OPTIONAL, '.shop.Status'),
    ('created_at', 4, F.TYPE_MESSAGE, F.LABEL_OPTIONAL, '.google.protobuf.Timestamp'),
    ('lines', 5, F.TYPE_MESSAGE, F.LABEL_REPEATED, '.shop.Order.Line'),
    ('tags', 6, F.TYPE_STRING, F.LABEL_REPEATED, None),
    ('ratio', 7, F.TYPE_FLOAT, F.LABEL_OPTIONAL, None),
    ('paid', 8, F.TYPE_BOOL, F.LABEL_OPTIONAL, None),
    ('note', 9, F.TYPE_BYTES, F.LABEL_OPTIONAL, None),
    ('attrs', 10, F.TYPE_MESSAGE, F.LABEL_REPEATED, '.shop.Order.AttrsEntry'),
    ('weight', 11, F.TYPE_DOUBLE, F.LABEL_OPTIONAL, None),
):
    field = order.field.add(name=name, number=number, type=kind, label=label)
    if type_name:
        field.type_name = type_name
POOL = descriptor_pool.DescriptorPool()
POOL.AddSerializedFile(timestamp_pb2.DESCRIPTOR.serialized_pb)
POOL.Add(FILE)
Order = message_factory.GetMessageClass(POOL.FindMessageTypeByName('shop.Order'))
'''


def orders(Order, count):
    for i in range(count):
        order = Order(order_id=f'o-{i}', amount_cents=2**53 + i, status=i % 2,
                      tags=['a', 'b'][: i % 3], ratio=0.1 * i, paid=bool(i % 2),
                      note=bytes([i, 255]), weight=i / 3)
        order.created_at.FromSeconds(1_764_000_000 + i)
        if i % 4:
            order.created_at.nanos = 1000 * i
        for n in range(i % 3):
            order.lines.add(sku=f's{n}', quantity=n)
        if i % 2:
            order.attrs['k'] = i
        yield order


def test_protobuf_messages_reach_blocks_as_message_to_dict_gives_them(
    mage_project, kafka_bootstrap, topics, tmp_path,  # noqa: F811
):
    from google.protobuf.json_format import MessageToDict

    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    project = Path(mage_project)
    # A package of its own name: the project folder is named test on CI, which Python's own
    # test package shadows, so <project>.schemas did not import there.
    package = f'shop_schemas_{uuid.uuid4().hex[:8]}'
    (project / package).mkdir()
    (project / package / '__init__.py').write_text('')
    (project / package / 'orders_pb2.py').write_text(ORDER_MODULE)
    namespace = {}
    exec(ORDER_MODULE, namespace)  # noqa: S102 - the module written above
    sent = list(orders(namespace['Order'], 60))

    suffix = uuid.uuid4().hex[:8]
    pipeline = Pipeline.create(f'proto_{suffix}', pipeline_type=PipelineType.STREAMING,
                               repo_path=mage_project)

    def add(name, kind, code, upstream=()):
        block = Block.create(f'proto_{suffix}_{name}', kind, mage_project, language='yaml')
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('source', 'data_loader', f'''
        connector_type: kafka
        bootstrap_server: "{{{{ env_var('KAFKA_BOOTSTRAP') }}}}"
        topic: {topics[0]}
        consumer_group: g_{suffix}
        auto_offset_reset: earliest
        batch_size: 100
        timeout_ms: 200
        serde_config:
          serialization_method: PROTOBUF
          schema_classpath: {package}.orders_pb2.Order
    ''')
    add('sink', 'data_exporter', f'''
        connector_type: kafka
        bootstrap_server: "{{{{ env_var('KAFKA_BOOTSTRAP') }}}}"
        topic: {topics[1]}
    ''', [source])
    log_path = tmp_path / 'run.log'
    run = None
    try:
        producer = KafkaProducer(bootstrap_servers=kafka_bootstrap)
        for order in sent:
            producer.send(topics[0], key=order.order_id.encode(),
                          value=order.SerializeToString())
        producer.flush()
        producer.close()
        with open(log_path, 'w') as log:
            run = subprocess.Popen(
                [sys.executable, '-c', RUN, pipeline.uuid, mage_project],
                cwd=mage_project, stdout=log, stderr=subprocess.STDOUT,
                env=dict(os.environ, KAFKA_BOOTSTRAP=kafka_bootstrap,
                         MAGE_ENGINE_PATH=str(stream_service_binary()),
                         MAGE_STREAM_RUNTIME='engine'),
            )
        out = consume(out_consumer(kafka_bootstrap, topics[1]), len(sent), timeout=180)
        assert 'runs on the engine' in log_path.read_text(), log_path.read_text()[-3000:]
        expected = {o.order_id: MessageToDict(o) for o in sent}
        got = {m['orderId']: m for m in out}
        assert len(out) == len(sent), log_path.read_text()[-3000:]
        for order_id, message in expected.items():
            # The same values in the same JSON forms; json round trips make the floats of
            # both sides the numbers their text says.
            assert json.loads(json.dumps(got[order_id])) == json.loads(json.dumps(message)), \
                order_id
        box = project / '.mage' / 'triggers' / pipeline.uuid / '0' / 'box'
        manifest = json.loads((box / 'service.json').read_text())
        kafka = manifest['pipelines'][0]['stream']['source']
        assert kafka['config']['serde_config']['message'] == 'shop.Order'
    finally:
        if run and run.poll() is None:
            run.kill()
            run.wait()
        pipeline.delete()
