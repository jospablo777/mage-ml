// Node runs inFlight.ts directly (type stripping): `yarn test:unit`.
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { onceInFlight, writeKey } from '../../api/utils/inFlight.ts';

describe('writes in flight (I-941)', () => {
  test('a second identical write before the first answers is not sent again', async () => {
    let sent = 0;
    let finish;
    const start = () => {
      sent += 1;
      return new Promise((resolve) => { finish = resolve; });
    };
    const key = writeKey('post', '/api/pipelines/p/pipeline_runs', '{"a":1}');
    const first = onceInFlight(key, start);
    const second = onceInFlight(key, start);
    assert.equal(sent, 1);
    finish('answer');
    assert.equal(await first, 'answer');
    assert.equal(await second, 'answer');
    // Once answered, the same write is sent again.
    const third = onceInFlight(key, start);
    assert.equal(sent, 2);
    finish('again');
    assert.equal(await third, 'again');
  });

  test('reads, uploads and different bodies are never grouped', () => {
    assert.equal(writeKey('GET', '/api/pipelines', null), null);
    assert.equal(writeKey('POST', '/api/files', { file: 'form data' }), null);
    assert.notEqual(writeKey('PUT', '/api/x/1', '{"a":1}'), writeKey('PUT', '/api/x/1', '{"a":2}'));
    assert.notEqual(writeKey('PUT', '/api/x/1', '{}'), writeKey('DELETE', '/api/x/1', '{}'));
  });

  test('a failed write is forgotten, so trying again sends it', async () => {
    const key = writeKey('DELETE', '/api/x/2', null);
    await assert.rejects(onceInFlight(key, () => Promise.reject(new Error('down'))));
    let sent = 0;
    await onceInFlight(key, () => { sent += 1; return Promise.resolve('ok'); });
    assert.equal(sent, 1);
  });
});
