"""
Code the Rust block SDK keeps a copy of: the SDK builds alone in a user's block project, so
it cannot depend on the engine's crates. The parts that decide security stay the same in
both copies; error handling may differ (anyhow in the SDK, String in the engine).
"""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[6]
SDK_POSTGRES = ROOT / 'mage_ai/data_preparation/models/block/rust/sdk/src/postgres.rs'
ENGINE_TLS = ROOT / 'mage_ai/pipeline_services/service/crates/pg/src/tls.rs'


def item(text: str, start: str) -> str:
    """The braced item that starts with `start`, without comments or whitespace."""
    at = text.index(start)
    depth = 0
    for end in range(text.index('{', at), len(text)):
        if text[end] == '{':
            depth += 1
        elif text[end] == '}':
            depth -= 1
            if depth == 0:
                break
    return re.sub(r'\s+', '', re.sub(r'//[^\n]*', '', text[at:end + 1]))


class PostgresTlsCopyTest(unittest.TestCase):
    def test_the_sdk_checks_certificates_as_the_engine_does(self):
        sdk, engine = SDK_POSTGRES.read_text(), ENGINE_TLS.read_text()
        for start in ('pub enum Check', 'struct Verifier', 'impl ServerCertVerifier for Verifier'):
            with self.subTest(start):
                self.assertEqual(item(sdk, start), item(engine, start),
                                 f'{start} differs between {SDK_POSTGRES.name} and the '
                                 f'engine\'s pg/src/tls.rs; change both')
