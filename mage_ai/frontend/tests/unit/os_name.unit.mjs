// Node runs osName.ts directly (type stripping): `yarn test:unit`.
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { osName } from '../../utils/osName.ts';

const LINUX_CHROME = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131.0 Safari/537.36';
const ANDROID = 'Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 Chrome/131.0 Mobile';
const CROS = 'Mozilla/5.0 (X11; CrOS x86_64 14541.0.0) AppleWebKit/537.36 Chrome/131.0';
const MAC = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 Safari/605.1.15';

describe('the operating system from the browser', () => {
  test('Linux platforms are Linux, not macOS', () => {
    assert.equal(osName('Linux x86_64', LINUX_CHROME), 'Linux');
    assert.equal(osName('Linux aarch64', LINUX_CHROME), 'Linux');
    assert.equal(osName('Linux', LINUX_CHROME), 'Linux');
    assert.equal(osName(undefined, LINUX_CHROME), 'Linux');
  });

  test('Android and ChromeOS report Linux platforms too', () => {
    assert.equal(osName('Linux armv8l', ANDROID), 'Android');
    assert.equal(osName('Android', ANDROID), 'Android');
    assert.equal(osName('Linux x86_64', CROS), 'ChromeOS');
    assert.equal(osName('Chrome OS', CROS), 'ChromeOS');
  });

  test('macOS, Windows and iOS as before', () => {
    assert.equal(osName('MacIntel', MAC), 'macOS');
    assert.equal(osName('macOS', MAC), 'macOS');
    assert.equal(osName('Win32', 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'), 'Windows');
    assert.equal(osName('iPhone', 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0)'), 'iOS');
  });

  test('an unknown platform falls back to the user agent, then macOS', () => {
    assert.equal(osName('FreeBSD amd64', 'Mozilla/5.0 (Windows NT 10.0)'), 'Windows');
    assert.equal(osName(null, null), 'macOS');
    assert.equal(osName('', ''), 'macOS');
  });
});
