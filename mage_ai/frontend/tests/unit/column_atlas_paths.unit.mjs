// Node runs paths.ts directly (type stripping): `yarn test:unit`.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  isDataFilePath,
  isDataFolderPath,
  isTableFilePath,
  isTextDataFilePath,
} from '../../components/ColumnAtlas/paths.ts';

test('data files open as tables first; JSON as text, with a table on request', () => {
  for (const path of ['a.csv', 'd/A.PARQUET', 'a.tsv.gz', 'a.jsonl.zst', 'a.json.gzip',
    'a.xlsx', 'a.ods', 'a.feather']) {
    assert.ok(isDataFilePath(path), path);
    assert.ok(isTableFilePath(path), path);
  }
  assert.ok(!isDataFilePath('settings.json'));
  assert.ok(isTableFilePath('settings.json'));
  for (const path of ['a.txt', 'a.gz', 'a.parquet.gz', 'a.xlsx.gz', 'a.py', null, '']) {
    assert.ok(!isTableFilePath(path), String(path));
  }
});

test('text is offered for uncompressed text formats only', () => {
  for (const path of ['a.csv', 'a.tab', 'a.ndjson', 'a.json']) {
    assert.ok(isTextDataFilePath(path), path);
  }
  for (const path of ['a.csv.gz', 'a.xlsx', 'a.parquet']) {
    assert.ok(!isTextDataFilePath(path), path);
  }
});

test('a folder path ends with a slash, encoded or not, and opens as a table', () => {
  assert.ok(isDataFolderPath('data/sales/'));
  assert.ok(isDataFolderPath(encodeURIComponent('data/sales/')));
  assert.ok(isDataFilePath('data/sales/'));
  assert.ok(!isDataFolderPath('data/sales'));
  assert.ok(!isDataFolderPath(null));
});
