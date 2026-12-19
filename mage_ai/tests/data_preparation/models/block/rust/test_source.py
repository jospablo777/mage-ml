import json
import os
import tempfile
import textwrap
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import polars as pl

from mage_ai.data_preparation.models.block.rust import exchange
from mage_ai.data_preparation.models.block.rust import source as block_source
from mage_ai.data_preparation.models.block.rust import workspace as ws
from mage_ai.data_preparation.models.constants import BlockType
from mage_ai.tests.base_test import TestCase

TRANSFORMER = '''use mage::prelude::*;

// fn load_data() in a comment is not a function.
fn transform(data: LazyFrame) -> Result<LazyFrame> {
    let text = "fn export_data(";
    Ok(data)
}

fn test_rows(output: &DataFrame) -> Result<()> {
    Ok(())
}

pub fn test_columns(output: &DataFrame) -> bool {
    true
}
'''


class SourceTest(TestCase):
    def test_the_block_function_and_tests_are_found(self):
        source = block_source.analyze(TRANSFORMER, BlockType.TRANSFORMER)
        self.assertEqual(source.function, 'transform')
        self.assertEqual(source.tests, ['test_rows', 'test_columns'])
        self.assertEqual(block_source.function_line(TRANSFORMER, 'transform'), 4)

    def test_functions_in_comments_and_strings_do_not_count(self):
        self.assertEqual(
            block_source.function_names(TRANSFORMER),
            ['transform', 'test_rows', 'test_columns'],
        )
        with self.assertRaisesRegex(block_source.RustSourceError, 'no `load_data` function'):
            block_source.analyze(TRANSFORMER, BlockType.DATA_LOADER)

    def test_a_url_in_a_string_is_not_a_comment(self):
        """// in "https://..." was taken for a comment, which left the string open and hid
        every function up to the next quote."""
        code = textwrap.dedent('''
            use mage::prelude::*;

            const BASE_URL: &str = "https://api.example.com";

            fn get(url: &str) -> Result<String> {
                Ok(format!("{BASE_URL}/{url}"))
            }

            fn load_data() -> Result<DataFrame> {
                let _ = get("orders")?;
                Ok(df!("id" => [1])?)
            }
        ''')

        self.assertEqual(block_source.function_names(code), ['get', 'load_data'])
        self.assertEqual(block_source.function_line(code, 'load_data'), 10)

    def test_quotes_in_comments_and_char_literals_do_not_open_strings(self):
        code = textwrap.dedent('''
            // a "quote in a comment
            fn transform(data: LazyFrame) -> Result<LazyFrame> {
                let quote = '"';
                let raw = r#"a "raw" string with // inside"#;
                Ok(data)
            }

            /* a block comment with " */
            fn test_rows(output: &DataFrame) -> Result<()> {
                Ok(())
            }
        ''')

        self.assertEqual(block_source.function_names(code), ['transform', 'test_rows'])

    def test_lifetimes_are_not_char_literals(self):
        code = textwrap.dedent('''
            fn first<'a>(text: &'a str) -> &'a str {
                text
            }

            fn transform(data: LazyFrame) -> Result<LazyFrame> {
                Ok(data)
            }
        ''')

        self.assertEqual(block_source.function_names(code), ['first', 'transform'])

    def test_a_missing_function_names_the_ones_defined(self):
        with self.assertRaisesRegex(
            block_source.RustSourceError, r'defines `fn transform\(\.\.\.\)`; it defines helper',
        ):
            block_source.analyze('fn helper() {}\n', BlockType.TRANSFORMER)

    def test_a_main_function_is_rejected(self):
        with self.assertRaisesRegex(block_source.RustSourceError, 'Mage generates it'):
            block_source.analyze('fn main() {}\nfn transform() {}\n', BlockType.TRANSFORMER)

    def test_the_generated_main_keeps_the_block_lines(self):
        source = block_source.analyze(TRANSFORMER, BlockType.TRANSFORMER)
        main = block_source.main_rs(source)
        self.assertTrue(main.startswith(TRANSFORMER))
        self.assertEqual(main[len(TRANSFORMER):], 'include!("mage_main.rs");\n')
        generated = block_source.generated_main(source)
        self.assertIn('mage::main(transform, vec![', generated)
        self.assertIn('mage::test("test_rows", test_rows),', generated)


class WorkspaceTest(TestCase):
    def test_every_environment_builds_with_the_patched_sql_server_driver(self):
        """The project's Cargo.toml patches tiberius to the SDK's copy (bulk loads into
        datetimeoffset(6) failed on SQL Server): a new one has it, one made before gets it
        added once, with nothing else changed."""
        import tomllib

        workspace = ws.init(tempfile.mkdtemp())
        manifest = tomllib.loads(workspace.cargo_toml.read_text())
        self.assertEqual(manifest['patch']['crates-io']['tiberius'],
                         {'path': '.mage/sdk/vendor/tiberius'})
        self.assertTrue((workspace.sdk / 'vendor' / 'tiberius' / 'PATCHES.md').is_file())
        self.assertFalse(ws.ensure_patches(workspace.cargo_toml))

        older = Path(tempfile.mkdtemp()) / 'Cargo.toml'
        before = '[workspace]\nmembers = [".mage/blocks/*"]\n\n[workspace.dependencies]\n' \
                 'mage-block = { path = ".mage/sdk" }\nregex = "1"  # mine\n'
        older.write_text(before)
        self.assertTrue(ws.ensure_patches(older))
        text = older.read_text()
        self.assertTrue(text.startswith(before))
        self.assertEqual(tomllib.loads(text)['patch']['crates-io']['tiberius']['path'],
                         '.mage/sdk/vendor/tiberius')
        self.assertFalse(ws.ensure_patches(older))

        # A [patch.crates-io] of the user's own: the entry goes under it.
        own = Path(tempfile.mkdtemp()) / 'Cargo.toml'
        own.write_text(before + '\n[patch.crates-io]\nregex = { path = "../regex" }\n')
        self.assertTrue(ws.ensure_patches(own))
        patches = tomllib.loads(own.read_text())['patch']['crates-io']
        self.assertEqual(set(patches), {'regex', 'tiberius'})
        # One that patches tiberius itself, and a file that is not TOML, are left alone.
        theirs = Path(tempfile.mkdtemp()) / 'Cargo.toml'
        theirs.write_text(before + '[patch.crates-io]\ntiberius = { git = "x" }\n')
        self.assertFalse(ws.ensure_patches(theirs))
        broken = Path(tempfile.mkdtemp()) / 'Cargo.toml'
        broken.write_text('[workspace')
        self.assertFalse(ws.ensure_patches(broken))
        self.assertEqual(broken.read_text(), '[workspace')

    def test_init_creates_the_environment_and_keeps_edits(self):
        repo = tempfile.mkdtemp()
        workspace = ws.init(repo)
        self.assertTrue(workspace.cargo_toml.exists())
        self.assertIn('1.98.0', workspace.toolchain_toml.read_text())
        self.assertEqual((workspace.root / '.gitignore').read_text(), '.mage/\n')
        self.assertTrue((workspace.sdk / 'src' / 'lib.rs').exists())
        self.assertFalse((workspace.sdk / 'target').exists())
        self.assertIn('rayon', ws.dependencies(workspace))
        # New workspaces start from the SDK's tested versions.
        self.assertIn('name = "polars"', workspace.cargo_lock.read_text())

        workspace.cargo_toml.write_text(
            workspace.cargo_toml.read_text().replace('rayon = "1"', 'rayon = "1"\nregex = "1"'),
        )
        ws.init(repo)
        self.assertIn('regex', ws.dependencies(workspace))

    def test_the_sdk_is_copied_again_only_when_it_changes(self):
        workspace = ws.init(tempfile.mkdtemp())
        lib = workspace.sdk / 'src' / 'lib.rs'
        modified = lib.stat().st_mtime_ns
        ws.sync_sdk(workspace)
        self.assertEqual(lib.stat().st_mtime_ns, modified)

    def test_a_changed_sdk_is_copied_with_new_times(self):
        """Cargo rebuilds a path dependency only for a source newer than its last build.
        The copy kept the SDK's own times, and an SDK installed with older times than the
        last block build (uv links files from its cache; an image keeps its build's times)
        left blocks built on the old SDK: one with a compile error in it still built and
        ran. The copy's files are also made under the user's umask."""
        import time
        from unittest import mock

        sdk = Path(tempfile.mkdtemp())
        (sdk / 'src').mkdir()
        (sdk / 'src' / 'lib.rs').write_text('pub fn a() {}\n')
        (sdk / 'Cargo.toml').write_text('[package]\nname = "mage-block"\n')
        (sdk / 'target').mkdir()
        (sdk / 'target' / 'big').write_text('x')
        for path in (sdk / 'src' / 'lib.rs', sdk / 'Cargo.toml', sdk / 'src'):
            os.utime(path, (1_600_000_000, 1_600_000_000))
            path.chmod(0o775 if path.is_dir() else 0o664)
        started = time.time() - 1
        previous = os.umask(0o077)
        try:
            with mock.patch.object(ws, 'SDK_SOURCE', sdk), mock.patch.object(
                ws, '_sdk_digest_cache', None,
            ):
                workspace = ws.init(tempfile.mkdtemp())
        finally:
            os.umask(previous)
        lib = workspace.sdk / 'src' / 'lib.rs'
        self.assertGreater(lib.stat().st_mtime, started)
        self.assertGreater((workspace.sdk / 'Cargo.toml').stat().st_mtime, started)
        self.assertEqual(lib.stat().st_mode & 0o777, 0o600)
        self.assertEqual((workspace.sdk / 'src').stat().st_mode & 0o777, 0o700)
        self.assertFalse((workspace.sdk / 'target').exists())

    def test_the_sdk_digest_skips_build_output_and_sees_changed_files(self):
        from unittest import mock

        sdk = Path(tempfile.mkdtemp())
        (sdk / 'src').mkdir()
        (sdk / 'src' / 'lib.rs').write_text('pub fn a() {}\n')
        (sdk / 'target' / 'release').mkdir(parents=True)
        (sdk / 'target' / 'release' / 'big').write_bytes(b'x' * 100)
        with mock.patch.object(ws, 'SDK_SOURCE', sdk), mock.patch.object(
            ws, '_sdk_digest_cache', None,
        ):
            first = ws.sdk_digest()
            (sdk / 'target' / 'release' / 'other').write_bytes(b'y')
            (sdk / 'Cargo.lock').write_text('# lock\n')
            self.assertEqual(ws.sdk_digest(), first)
            (sdk / 'src' / 'lib.rs').write_text('pub fn b() {}\n')
            self.assertNotEqual(ws.sdk_digest(), first)

    def test_the_sdk_digest_sees_a_rewrite_with_the_same_size_and_time(self):
        """
        ext4 records modification times at the kernel tick, so a file written twice within
        a few milliseconds keeps its size and time; the digest of the first content stayed.
        """
        from unittest import mock

        sdk = Path(tempfile.mkdtemp())
        (sdk / 'src').mkdir()
        lib = sdk / 'src' / 'lib.rs'
        lib.write_text('pub fn a() {}\n')
        with mock.patch.object(ws, 'SDK_SOURCE', sdk), mock.patch.object(
            ws, '_sdk_digest_cache', None,
        ):
            first = ws.sdk_digest()
            modified = lib.stat().st_mtime_ns
            lib.write_text('pub fn b() {}\n')
            os.utime(lib, ns=(modified, modified))
            self.assertNotEqual(ws.sdk_digest(), first)

    def test_the_digest_of_sdk_files_older_than_the_settle_time_is_cached(self):
        from unittest import mock

        sdk = Path(tempfile.mkdtemp())
        (sdk / 'src').mkdir()
        lib = sdk / 'src' / 'lib.rs'
        lib.write_text('pub fn a() {}\n')
        old = lib.stat().st_mtime_ns - 60_000_000_000
        os.utime(lib, ns=(old, old))
        with mock.patch.object(ws, 'SDK_SOURCE', sdk), mock.patch.object(
            ws, '_sdk_digest_cache', None,
        ):
            first = ws.sdk_digest()
            with mock.patch.object(Path, 'read_bytes', side_effect=AssertionError('read')):
                self.assertEqual(ws.sdk_digest(), first)

    def test_a_workspace_without_the_sdk_dependency_is_explained(self):
        workspace = ws.init(tempfile.mkdtemp())
        workspace.cargo_toml.write_text('[workspace]\nmembers = []\n')
        with self.assertRaisesRegex(ws.RustWorkspaceError, 'must list mage-block'):
            ws.dependencies(workspace)

    def test_crate_names_are_valid_and_distinct(self):
        self.assertRegex(ws.crate_name('Load Orders!'), r'^block_load_orders_[0-9a-f]{8}$')
        self.assertNotEqual(ws.crate_name('a-b'), ws.crate_name('a_b'))

    def test_block_crates_depend_on_the_workspace_crates(self):
        manifest = ws.block_manifest('block_x', ['mage-block', 'regex'])
        self.assertIn('mage-block = { workspace = true }', manifest)
        self.assertIn('regex = { workspace = true }', manifest)
        self.assertIn('dead_code = "allow"', manifest)

    @patch.dict(os.environ, {'MAGE_RUST_FEATURES': ''})
    def test_a_block_crate_turns_on_the_sdk_features_its_code_uses(self):
        code = (
            'use mage::prelude::*;\nuse mage::storage::Storage;\n'
            'use mage::{duckdb::DuckDb, feast};\n// mage::nothing is not a feature\n'
        )
        self.assertEqual(ws.sdk_features([code]), ['duckdb', 'feast', 'storage'])
        self.assertEqual(ws.sdk_features(['use mage::prelude::*;']), [])
        self.assertEqual(
            ws.sdk_features(['mage::models::audit(&context, "churn", &f, "id", &[], &s)?;']),
            ['models'],
        )
        self.assertEqual(ws.sdk_features(['let llm = mage::llm::Llm::from_env()?;']), ['llm'])
        workspace = ws.init(tempfile.mkdtemp())
        directory = ws.write_block_crate(workspace, 'block_s3', {'main.rs': code})
        manifest = (directory / 'Cargo.toml').read_text()
        self.assertIn(
            'mage-block = { workspace = true, features = ["duckdb", "feast", "storage"] }',
            manifest,
        )

    @patch.dict(os.environ, {'MAGE_RUST_FEATURES': 'mysql, storage,not_a_feature'})
    def test_features_listed_for_every_block_join_the_ones_its_code_uses(self):
        self.assertEqual(
            ws.sdk_features(['use mage::duckdb::DuckDb;']), ['duckdb', 'mysql', 'storage'],
        )
        self.assertEqual(ws.sdk_features(['use mage::prelude::*;']), ['mysql', 'storage'])

    def test_files_are_rewritten_only_when_they_change(self):
        workspace = ws.init(tempfile.mkdtemp())
        directory = ws.write_block_crate(workspace, 'block_x', {'main.rs': 'fn x() {}\n'})
        main = directory / 'src' / 'main.rs'
        modified = main.stat().st_mtime_ns
        ws.write_block_crate(workspace, 'block_x', {'main.rs': 'fn x() {}\n'})
        self.assertEqual(main.stat().st_mtime_ns, modified)


class ExchangeTest(TestCase):
    def setUp(self):
        super().setUp()
        self.directory = tempfile.mkdtemp()

    def test_tables_cross_as_arrow_files(self):
        entries = exchange.write_inputs([
            pl.DataFrame({'a': [1, None]}),
            pd.DataFrame({'b': ['x', None]}),
            None,
            {'rate': 2},
        ], self.directory)
        self.assertEqual([entry['kind'] for entry in entries], ['frame', 'frame', 'empty', 'json'])
        self.assertEqual(
            pl.read_ipc(os.path.join(self.directory, entries[1]['path'])).to_dicts(),
            [{'b': 'x'}, {'b': None}],
        )
        with open(os.path.join(self.directory, entries[3]['path'])) as file:
            self.assertEqual(json.load(file), {'rate': 2})

    def test_a_categorical_with_missing_values_crosses(self):
        """
        pandas keeps the code -1 under a missing category, and Polars rejected the Arrow
        file: "The dictionary key must fit in a `usize`, but -1 does not". Every Rust block
        that read such a column failed.
        """
        frame = pd.DataFrame({
            'kind': pd.Categorical(['x', None, 'y', None]),
            'empty': pd.Categorical([None, None, None, None], categories=[]),
        })
        [entry] = exchange.write_inputs([frame], self.directory)

        read = pl.read_ipc(os.path.join(self.directory, entry['path']))
        self.assertEqual(read['kind'].to_list(), ['x', None, 'y', None])
        self.assertEqual(read['empty'].to_list(), [None, None, None, None])

    def test_unsupported_values_name_their_type(self):
        with self.assertRaisesRegex(exchange.RustExchangeError, 'is of type object'):
            exchange.write_inputs([object()], self.directory)

    def test_variables_that_json_cannot_hold_are_skipped(self):
        values, skipped = exchange.variables_for_rust({'a': 1, 'b': float('nan'), 'c': {'d': 2}})
        self.assertEqual(values, {'a': 1, 'c': {'d': 2}})
        self.assertEqual(skipped, ['b'])

    def test_outputs_are_read_back(self):
        frame = pl.DataFrame({'a': [1, 2]})
        frame.write_ipc(os.path.join(self.directory, 'out.arrow'), compression='uncompressed')
        Path(self.directory, 'out.json').write_text('[1, 2]')
        outputs, tests = exchange.read_outputs(dict(outputs=[
            dict(kind='frame', format='ipc', path='out.arrow'),
            dict(kind='json', path='out.json'),
            dict(kind='decision', value=True),
        ], tests=[dict(name='t', passed=True)]), self.directory)
        self.assertEqual(outputs[0].to_dicts(), [{'a': 1}, {'a': 2}])
        self.assertEqual(outputs[1:], [[1, 2], True])
        self.assertEqual(tests, [dict(name='t', passed=True)])


class ProjectFilesTest(TestCase):
    def test_rust_blocks_are_found_with_their_types_and_uuids(self):
        from mage_ai.data_preparation.models.block.rust import project

        repo = Path(tempfile.mkdtemp())
        for relative in ('transformers/clean.rs', 'data_loaders/files/read.rs',
                         'transformers/other.py', 'rust/.mage/blocks/x/src/main.rs'):
            (repo / relative).parent.mkdir(parents=True, exist_ok=True)
            (repo / relative).write_text('')
        found = [(item.block_type, item.uuid, item.label) for item in project.block_files(repo)]
        self.assertEqual(found, [
            (BlockType.DATA_LOADER, 'files/read', 'data_loaders/files/read.rs'),
            (BlockType.TRANSFORMER, 'clean', 'transformers/clean.rs'),
        ])


class BinaryCacheTest(TestCase):
    """Cached block binaries: their use is recorded beside them, never in their own
    modification time, which makes macOS check the executable again (0.5 s a run)."""

    def setUp(self):
        from unittest import mock

        from mage_ai.data_preparation.models.block.rust import build

        super().setUp()
        self.build = build
        self.root = Path(tempfile.mkdtemp())
        patch = mock.patch.object(build, 'binary_cache_dir', lambda: self.root)
        patch.start()
        self.addCleanup(patch.stop)

    def binary(self, key: str, crate: str, size: int = 10) -> Path:
        path = self.root / key / crate
        path.parent.mkdir(parents=True)
        # A program's header and mode: the cache rebuilds an entry that is neither (I-1115).
        path.write_bytes(b'\x7fELF' + b'x' * max(size - 4, 0))
        path.chmod(0o755)
        os.utime(path, (1_000_000, 1_000_000))
        return path

    def test_a_cache_hit_leaves_the_binary_untouched(self):
        from types import SimpleNamespace

        binary = self.binary('key', 'block_a')
        built = self.build.build(SimpleNamespace(key='key', crate='block_a'))
        self.assertTrue(built.cached)
        self.assertEqual(binary.stat().st_mtime, 1_000_000)
        self.assertTrue(self.build._used_marker(binary).exists())

    def test_the_least_recently_run_binary_goes_first(self):
        from unittest import mock

        old_build_recent_run = self.binary('k1', 'block_a', size=600_000)
        recent_build_old_run = self.binary('k2', 'block_b', size=600_000)
        os.utime(recent_build_old_run, (2_000_000, 2_000_000))
        self.build._mark_used(old_build_recent_run)
        with mock.patch.object(self.build, 'BINARY_CACHE_MB', 1):
            self.build.prune_binary_cache()
        self.assertTrue(old_build_recent_run.exists())
        self.assertFalse(recent_build_old_run.exists())
        self.assertFalse((self.root / 'k2').exists())

    def test_new_blocks_in_the_lock_keep_the_other_blocks_cached(self):
        lock = self.root / 'Cargo.lock'
        base = textwrap.dedent('''
            version = 4

            [[package]]
            name = "anyhow"
            version = "1.0.99"
            source = "registry+https://github.com/rust-lang/crates.io-index"

            [[package]]
            name = "block_a_1234abcd"
            version = "0.0.0"
            dependencies = ["anyhow", "mage-block"]
        ''')
        lock.write_text(base)
        before = self.build._lock_fingerprint(lock)
        lock.write_text(base + textwrap.dedent('''
            [[package]]
            name = "block_b_5678abcd"
            version = "0.0.0"
            dependencies = ["anyhow", "mage-block"]
        '''))
        self.assertEqual(self.build._lock_fingerprint(lock), before)
        lock.write_text(base.replace('1.0.99', '1.0.100'))
        self.assertNotEqual(self.build._lock_fingerprint(lock), before)
