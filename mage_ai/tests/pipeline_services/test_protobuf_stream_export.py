"""
Kafka sources with Protobuf messages on the engine: the export imports the class Mage's
schema_classpath names and gives the engine its descriptors (the message's file and every
file it imports) and full name; PROTOBUF without schema_classpath reads JSON, as Mage does.
"""
import base64
import shutil
import sys
import tempfile
import textwrap
from pathlib import Path
from types import SimpleNamespace

from google.protobuf import descriptor_pb2

from mage_ai.pipeline_services.export import connectors
from mage_ai.pipeline_services.export.base import Capture
from mage_ai.tests.base_test import TestCase

# A message class as protoc would generate it, made from its descriptor so the test needs no
# protoc: shop.Order with a Timestamp, from google/protobuf/timestamp.proto.
ORDER_MODULE = '''
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory, timestamp_pb2

FILE = descriptor_pb2.FileDescriptorProto(
    name='shop/order.proto', package='shop', syntax='proto3',
    dependency=['google/protobuf/timestamp.proto'],
)
order = FILE.message_type.add(name='Order')
order.field.add(name='order_id', number=1, type=9, label=1)
order.field.add(name='created_at', number=2, type=11, label=1,
                type_name='.google.protobuf.Timestamp')
POOL = descriptor_pool.DescriptorPool()
POOL.AddSerializedFile(timestamp_pb2.DESCRIPTOR.serialized_pb)
POOL.Add(FILE)
Order = message_factory.GetMessageClass(POOL.FindMessageTypeByName('shop.Order'))
'''


class ProtobufStreamExportTest(TestCase):
    def setUp(self):
        super().setUp()
        self.folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.folder, True)
        self.project = self.folder / f'proto_{id(self)}'
        (self.project / 'schemas').mkdir(parents=True)
        (self.project / 'schemas' / '__init__.py').write_text('')
        (self.project / 'schemas' / 'orders.py').write_text(ORDER_MODULE)
        self.addCleanup(self.forget_modules)

    def forget_modules(self):
        for name in [n for n in sys.modules if n.startswith(self.project.name)]:
            del sys.modules[name]

    def settings(self, serde):
        path = self.project / 'block.yaml'
        path.write_text(textwrap.dedent('''
            connector_type: kafka
            bootstrap_server: localhost:9092
            topic: orders
            consumer_group: shop
        ''') + serde)
        capture = Capture(name='t', project=self.project, manifest={})
        block = SimpleNamespace(uuid='orders_in', language='yaml', file_path=str(path),
                                configuration={}, upstream_block_uuids=[])
        problems = []
        found = connectors._stream_connector_settings(
            block, connectors.STREAM_SOURCES, 'source', SimpleNamespace(uuid='p', variables={}),
            capture, problems)
        return found, problems

    def test_the_class_gives_the_engine_its_descriptors(self):
        found, problems = self.settings(textwrap.dedent(f'''
            serde_config:
              serialization_method: PROTOBUF
              schema_classpath: {self.project.name}.schemas.orders.Order
        '''))
        self.assertEqual(problems, [])
        serde = found['config']['serde_config']
        self.assertEqual(serde['serialization_method'], 'PROTOBUF')
        self.assertEqual(serde['message'], 'shop.Order')
        files = descriptor_pb2.FileDescriptorSet.FromString(
            base64.b64decode(serde['descriptor_set'])).file
        # The imported file comes first, so each file's imports are there before it.
        self.assertEqual([f.name for f in files],
                         ['google/protobuf/timestamp.proto', 'shop/order.proto'])
        # The project's folders are not left on sys.path.
        self.assertNotIn(str(self.project.parent), sys.path)

    def test_without_a_class_messages_are_json(self):
        found, problems = self.settings('serde_config:\n  serialization_method: PROTOBUF\n')
        self.assertEqual(problems, [])
        self.assertNotIn('serde_config', found['config'])

    def test_a_class_that_cannot_be_imported_is_refused(self):
        for classpath in (f'{self.project.name}.schemas.missing.Order', 'Order',
                          f'{self.project.name}.schemas.orders.Refund'):
            with self.subTest(classpath=classpath):
                _, problems = self.settings(textwrap.dedent(f'''
                    serde_config:
                      serialization_method: PROTOBUF
                      schema_classpath: {classpath}
                '''))
                self.assertEqual(len(problems), 1, problems)
                self.assertIn(f'schema_classpath {classpath} could not be imported here',
                              problems[0])
