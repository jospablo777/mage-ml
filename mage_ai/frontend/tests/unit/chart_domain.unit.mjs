// Node runs domain.ts directly (type stripping): `yarn test:unit`.
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { finiteDomain, isDrawable } from '../../components/charts/domain.ts';

describe('chart domains', () => {
  test('missing and non-numeric values are left out', () => {
    assert.deepEqual(finiteDomain([3, undefined, null, NaN, 'x', 7, Infinity]), [3, 7]);
  });

  test('no value at all gives a domain a scale can use', () => {
    assert.deepEqual(finiteDomain([]), [0, 1]);
    assert.deepEqual(finiteDomain([undefined, NaN]), [0, 1]);
  });

  test('one value is widened around itself', () => {
    assert.deepEqual(finiteDomain([4]), [2, 6]);
    assert.deepEqual(finiteDomain([0, 0]), [-1, 1]);
  });

  test('a million values do not overflow the stack', () => {
    const values = Array.from({ length: 1_000_000 }, (_, i) => i);
    assert.deepEqual(finiteDomain(values), [0, 999_999]);
  });

  test('only finite numbers are drawn', () => {
    assert.equal(isDrawable(1.5), true);
    assert.equal(isDrawable(undefined), false);
    assert.equal(isDrawable(NaN), false);
  });
});
