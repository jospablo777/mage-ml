// Node runs ansiParts.ts directly (type stripping): `yarn test:unit`.
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { DARK_ANSI, LIGHT_ANSI, color256 } from '../../components/shared/ansiPalette.ts';
import { ansiParts } from '../../components/shared/ansiParts.ts';

describe('ANSI text in the theme', () => {
  test('standard colors come from the palette of the theme', () => {
    const [plain, red] = ansiParts('total \u001b[1;31m42\u001b[0m', DARK_ANSI);
    assert.equal(plain.content, 'total ');
    assert.deepEqual(red, { content: '42', style: { color: DARK_ANSI.red, fontWeight: '700' } });
    assert.equal(ansiParts('\u001b[91mx', LIGHT_ANSI)[0].style.color, LIGHT_ANSI.brightRed);
  });

  test('256 and true colors are kept; the first 16 indexes use the palette', () => {
    assert.equal(ansiParts('\u001b[38;5;1mx', DARK_ANSI)[0].style.color, DARK_ANSI.red);
    assert.equal(ansiParts('\u001b[38;5;196mx', DARK_ANSI)[0].style.color, 'rgb(255, 0, 0)');
    assert.equal(ansiParts('\u001b[38;2;10;20;30mx', DARK_ANSI)[0].style.color, 'rgb(10, 20, 30)');
    assert.equal(color256(244, DARK_ANSI), 'rgb(128, 128, 128)');
  });

  test('decorations and backgrounds', () => {
    const [part] = ansiParts('\u001b[2;3;4;9;44mx', DARK_ANSI);
    assert.deepEqual(part.style, {
      backgroundColor: DARK_ANSI.blue,
      fontStyle: 'italic',
      opacity: '0.7',
      textDecoration: 'underline line-through',
    });
  });

  test('text without escapes, and rich box drawing, stay as they are', () => {
    const box = '┏━━━━━━━┓\n┃ store ┃';
    assert.deepEqual(ansiParts(box, DARK_ANSI), [{ content: box, style: {} }]);
    assert.deepEqual(ansiParts('', DARK_ANSI), []);
  });
});

describe('terminal text as lines', async () => {
  const { ansiLines } = await import('../../components/shared/ansiParts.ts');
  const plain = (text) => ansiLines(text, DARK_ANSI).map(line => line.parts.map(p => p.content).join(''));

  test('one trailing newline is dropped; empty lines stay', () => {
    assert.deepEqual(plain('a\n\nb\n'), ['a', '', 'b']);
    assert.deepEqual(plain('a\r\n'), ['a']);
  });

  test('carriage returns keep what was written last', () => {
    assert.deepEqual(plain('working 10%\rworking 100%\n'), ['working 100%']);
    assert.deepEqual(plain('done\r'), ['done']);
  });

  test('OSC links keep their text', () => {
    const link = '\u001b]8;id=1;file:///tmp/x.py\u001b\\x.py:31\u001b]8;;\u001b\\';
    assert.deepEqual(plain(`warning ${link}`), ['warning x.py:31']);
  });

  test('a color goes on over a line break, and boxes are marked', () => {
    const lines = ansiLines('\u001b[31mone\ntwo\u001b[0m\n┃ store ┃', DARK_ANSI);
    assert.equal(lines[1].parts[0].style.color, DARK_ANSI.red);
    assert.deepEqual(lines.map(l => l.box), [false, false, true]);
  });
});
