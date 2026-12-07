// Node runs links.ts directly (type stripping): `yarn test:unit`.
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { fileHref, fileLinks } from '../../components/Terminal/links.ts';

const ROOT = '/home/src/proj';

function paths(line) {
  return fileLinks(line, ROOT).map(({ path, line: number }) => [path, number]);
}

describe('file paths in the terminal', () => {
  test('a traceback line links to the block file and its line', () => {
    const line = `  File "${ROOT}/transformers/clean.py", line 12, in clean`;
    assert.deepEqual(paths(line), [['transformers/clean.py', 12]]);
    const [link] = fileLinks(line, ROOT);
    assert.equal(line.slice(link.start, link.end), `${ROOT}/transformers/clean.py`);
  });

  test('relative paths from ls, grep -n and compilers link with their line', () => {
    assert.deepEqual(paths('data_loaders/load.sql:3:SELECT 1'), [['data_loaders/load.sql', 3]]);
    assert.deepEqual(paths('io_config.yaml  metadata.yaml'),
      [['io_config.yaml', undefined], ['metadata.yaml', undefined]]);
    assert.deepEqual(paths('error: rust/src/blocks/sum.rs:7:5 mismatched types'),
      [['rust/src/blocks/sum.rs', 7]]);
    assert.deepEqual(paths('./pipelines/p/metadata.yaml'), [['pipelines/p/metadata.yaml', undefined]]);
  });

  test("macOS's /private form of a /var project links too", () => {
    const tmp = '/var/folders/qc/T/tmp.1/proj';
    assert.deepEqual(fileLinks(`/private${tmp}/io_config.yaml`, tmp).map(l => l.path),
      ['io_config.yaml']);
    assert.deepEqual(fileLinks(`${tmp}/a.py`, `/private${tmp}`).map(l => l.path), ['a.py']);
    assert.deepEqual(fileLinks('/private/home/x/a.py', '/home/x'), []);
  });

  test('paths outside the project are text', () => {
    assert.deepEqual(paths('/usr/lib/python3.12/json/decoder.py:337'), []);
    assert.deepEqual(paths('/home/src/project2/x.py'), []);
    assert.deepEqual(paths('../other/x.py ~/notes.md'), []);
  });

  test('words that only look like files are not links', () => {
    assert.deepEqual(paths('pandas 2.3.3 numpy 2.1'), []);
    assert.deepEqual(paths('https://example.com/a.json'), []);
    assert.deepEqual(paths('no files here'), []);
  });

  test('the link opens the file editor under the base path', () => {
    assert.equal(fileHref('/mage', { end: 1, path: 'transformers/clean.py', start: 0 }),
      '/mage/files?file_path=transformers%2Fclean.py');
  });
});
