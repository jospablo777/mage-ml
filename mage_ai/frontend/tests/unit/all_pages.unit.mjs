// Node runs allPages.ts directly (type stripping): `yarn test:unit`.
// The audit log's download asked for 10,000 events once, the API's largest page, and a
// longer log was cut without a word (Linux campaign, L-110).
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { allPages } from '../../utils/allPages.ts';

function api(total) {
  const calls = [];
  const events = Array.from({ length: total }, (_, id) => ({ id }));
  const fetchPage = async (offset, limit) => {
    calls.push([offset, limit]);
    const page = events.slice(offset, offset + limit);
    return { records: page, next: offset + limit < total };
  };
  return { calls, fetchPage };
}

describe('every page of a list', () => {
  test('a log longer than a page comes whole, in order', async () => {
    const { calls, fetchPage } = api(25001);
    const records = await allPages(fetchPage, 10000);
    assert.equal(records.length, 25001);
    assert.deepEqual(records.map(({ id }) => id), Array.from({ length: 25001 }, (_, id) => id));
    assert.deepEqual(calls, [[0, 10000], [10000, 10000], [20000, 10000]]);
  });

  test('one page when the log fits', async () => {
    const { calls, fetchPage } = api(3);
    assert.equal((await allPages(fetchPage, 10000)).length, 3);
    assert.equal(calls.length, 1);
  });

  test('a page that is empty ends it, whatever next says', async () => {
    let calls = 0;
    const records = await allPages(async () => {
      calls += 1;
      return { records: [], next: true };
    }, 10000);
    assert.deepEqual(records, []);
    assert.equal(calls, 1);
  });

  test('a list that grows at its start while it is read gives each record once', async () => {
    // Newest first, as the audit log: event 30000 is recorded after the first page.
    let events = Array.from({ length: 25001 }, (_, i) => ({ id: 25000 - i }));
    const records = await allPages(async (offset, limit) => {
      const page = events.slice(offset, offset + limit);
      if (offset === 0) {
        events = [{ id: 30000 }, ...events];
      }
      return { records: page, next: offset + limit < events.length };
    }, 10000, ({ id }) => id);
    assert.equal(records.length, 25001);
    assert.equal(new Set(records.map(({ id }) => id)).size, 25001);
  });
});
