// Node runs keys.ts directly (type stripping): `yarn test:unit`.
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  DEFAULT_FONT_SIZE,
  MAX_FONT_SIZE,
  MIN_FONT_SIZE,
  nextFontSize,
  storedFontSize,
  terminalShortcut,
} from '../../components/Terminal/keys.ts';

describe('terminal shortcuts', () => {
  test('find is Cmd+F or Ctrl+Shift+F, on every system', () => {
    assert.equal(terminalShortcut({ key: 'f', metaKey: true }), 'search');
    assert.equal(terminalShortcut({ ctrlKey: true, key: 'F', shiftKey: true }), 'search');
  });

  test('keys the shell uses stay with the shell', () => {
    // Ctrl+F is readline's forward-char, Ctrl+C an interrupt, Ctrl+R history search.
    assert.equal(terminalShortcut({ ctrlKey: true, key: 'f' }), null);
    assert.equal(terminalShortcut({ ctrlKey: true, key: 'c' }), null);
    assert.equal(terminalShortcut({ ctrlKey: true, key: 'r' }), null);
    assert.equal(terminalShortcut({ key: 'f' }), null);
    assert.equal(terminalShortcut({ key: '=' }), null);
    assert.equal(terminalShortcut({ altKey: true, key: 'f', metaKey: true }), null);
    assert.equal(terminalShortcut({ ctrlKey: true, key: 'f', metaKey: true }), null);
  });

  test('zoom is Cmd or Ctrl with =, - and 0', () => {
    assert.equal(terminalShortcut({ key: '=', metaKey: true }), 'zoomIn');
    assert.equal(terminalShortcut({ ctrlKey: true, key: '+', shiftKey: true }), 'zoomIn');
    assert.equal(terminalShortcut({ ctrlKey: true, key: '-' }), 'zoomOut');
    assert.equal(terminalShortcut({ key: '0', metaKey: true }), 'zoomReset');
  });
});

describe('terminal font size', () => {
  test('steps by one within the limits', () => {
    assert.equal(nextFontSize(13, 'zoomIn'), 14);
    assert.equal(nextFontSize(13, 'zoomOut'), 12);
    assert.equal(nextFontSize(MAX_FONT_SIZE, 'zoomIn'), MAX_FONT_SIZE);
    assert.equal(nextFontSize(MIN_FONT_SIZE, 'zoomOut'), MIN_FONT_SIZE);
    assert.equal(nextFontSize(20, 'zoomReset'), DEFAULT_FONT_SIZE);
    assert.equal(nextFontSize(NaN, 'zoomIn'), DEFAULT_FONT_SIZE + 1);
  });

  test('a stored size out of range or not a number gives the default', () => {
    assert.equal(storedFontSize(15), 15);
    assert.equal(storedFontSize('16'), 16);
    assert.equal(storedFontSize(null), DEFAULT_FONT_SIZE);
    assert.equal(storedFontSize('large'), DEFAULT_FONT_SIZE);
    assert.equal(storedFontSize(200), DEFAULT_FONT_SIZE);
  });
});
