"""
Code the Rust block SDK and the mage command's Rust front end keep a copy of: each builds
alone (the SDK in a user's block project), so neither can depend on the engine's crates. The
parts that decide security stay the same in every copy; error handling may differ (anyhow in
the SDK, String in the engine and the CLI).
"""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[6]
SDK_POSTGRES = ROOT / 'mage_ai/data_preparation/models/block/rust/sdk/src/postgres.rs'
ENGINE_TLS = ROOT / 'mage_ai/pipeline_services/service/crates/pg/src/tls.rs'
CLI_TLS = ROOT / 'rust/mageml_cli/src/pg_tls.rs'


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
        for start in ('pub enum Check', 'struct Verifier', 'impl ServerCertVerifier for Verifier',
                      'fn trusted_roots', 'fn default_root_file'):
            with self.subTest(start):
                self.assertEqual(item(sdk, start), item(engine, start),
                                 f'{start} differs between {SDK_POSTGRES.name} and the '
                                 f'engine\'s pg/src/tls.rs; change both')

    def test_the_cli_checks_certificates_as_the_engine_does(self):
        cli, engine = CLI_TLS.read_text(), ENGINE_TLS.read_text()
        for start in ('pub enum Check', 'struct Verifier', 'impl ServerCertVerifier for Verifier',
                      'fn trusted_roots', 'fn default_root_file'):
            with self.subTest(start):
                self.assertEqual(item(cli, start), item(engine, start),
                                 f'{start} differs between {CLI_TLS.name} and the engine\'s '
                                 'pg/src/tls.rs; change both')
