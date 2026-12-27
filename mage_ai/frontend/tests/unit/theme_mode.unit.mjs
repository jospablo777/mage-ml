// The theme follows the system until the user chooses one (F-27), and the light theme's gray
// text can be read (F-26). `yarn test:unit`.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { afterEach, describe, test } from 'node:test';
import vm from 'node:vm';

import ts from 'typescript';

// mode.ts has enums, which Node doesn't strip: compile it first.
const source = readFileSync(
  new URL('../../oracle/styles/themes/mode.ts', import.meta.url), 'utf8');
const compiled = ts.transpileModule(source, {
  compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 },
}).outputText;
const { THEME_BOOT_SCRIPT, browserThemeMode, themeModeFromCookie } = await import(
  `data:text/javascript,${encodeURIComponent(compiled)}`);

function browser(cookie, prefersLight) {
  const matchMedia = () => ({ matches: prefersLight });
  globalThis.document = { cookie };
  globalThis.window = { matchMedia };

  const attributes = {};
  vm.runInNewContext(THEME_BOOT_SCRIPT, {
    document: {
      cookie,
      createElement: () => ({}),
      documentElement: { setAttribute: (name, value) => { attributes[name] = value; } },
      head: { appendChild: () => {} },
    },
    matchMedia,
    setTimeout: () => {},
  });
  // The script that runs before the page and the page must agree, or the page flashes.
  const boot = attributes['data-theme'] === 'light' ? 'light' : 'dark';
  assert.equal(browserThemeMode(), boot);
  return boot;
}

afterEach(() => {
  delete globalThis.document;
  delete globalThis.window;
});

describe('the color theme', () => {
  test('follows the system until one is chosen', () => {
    assert.equal(browser('', true), 'light');
    assert.equal(browser('other=1', true), 'light');
    assert.equal(browser('', false), 'dark');
  });

  test('the chosen one wins over the system', () => {
    assert.equal(browser('current_theme=0', true), 'dark');
    assert.equal(browser('a=b; current_theme=1; c=d', false), 'light');
  });

  test('the server and the build render dark', () => {
    assert.equal(themeModeFromCookie(undefined), 'dark');
  });
});

function luminance(hex) {
  const [r, g, b] = [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16) / 255)
    .map(c => (c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4));
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}

test('the light theme has a gray with enough contrast for text', () => {
  const palette = readFileSync(new URL('../../oracle/styles/themes/light.ts', import.meta.url), 'utf8');
  const gray = palette.match(/^ {4}gray: '(#[0-9A-F]{6})'/m)?.[1];
  assert.ok(gray, 'monotone.gray is its own color');
  assert.ok(1.05 / (luminance(gray) + 0.05) >= 4.5);
});
