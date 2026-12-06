// Node runs lines.ts directly (type stripping): `yarn test:unit`.
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  MAX_OUTPUT_LINES_SHOWN,
  appendLines,
  lastLinesShown,
} from '../../components/CodeBlock/CodeOutput/lines.ts';

describe('printed output lines', () => {
  test('300,000 lines are appended without the argument limit', () => {
    // lines.push(...text.split('\n')) threw "Maximum call stack size exceeded" and the
    // editor's page went blank.
    const text = Array.from({ length: 300000 }, (_, i) => `line ${i}`).join('\n');
    const lines = [];
    appendLines(lines, text);
    assert.equal(lines.length, 300000);
    assert.equal(lines.at(-1), 'line 299999');
  });

  test('the last lines are shown under a line that counts the others', () => {
    const lines = Array.from({ length: 300001 }, (_, i) => `line ${i}`);
    const shown = lastLinesShown(lines);
    assert.equal(shown.length, MAX_OUTPUT_LINES_SHOWN + 1);
    assert.equal(shown[0], `298,001 earlier lines not shown: the last 2,000 of 300,001.`);
    assert.equal(shown.at(-1), 'line 300000');
    assert.equal(shown[1], 'line 298001');
  });

  test('fewer lines are shown as they are', () => {
    const lines = ['a', 'b'];
    assert.equal(lastLinesShown(lines), lines);
  });
});
