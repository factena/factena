import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { appendOnlyChannelOptions } from './append-only-security-gateway';
import * as main from '../../src/main';

void test('shared runtime startup is available to the isolated test entrypoint', () => {
  assert.equal(
    typeof (main as Record<string, unknown>).startServerRuntime,
    'function',
  );
});

void test('append-only gate rejects Mongo modes without transactional authentication', () => {
  const old = { ...process.env };

  try {
    Object.assign(process.env, {
      NODE_ENV: 'test',
      EVENT_STORE_BACKEND: 'mongodb',
      MONGODB_TEST_WRITE_FENCE: 'true',
      MONGODB_TEST_WRITE_AUTH: 'true',
      EXPERIMENTAL_WRITE_AUTH: 'true',
    });
    delete process.env.MONGODB_EXPERIMENTAL_GROUP_COMMIT;
    delete process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE;
    assert.doesNotThrow(() => appendOnlyChannelOptions());

    for (const flag of [
      'MONGODB_EXPERIMENTAL_GROUP_COMMIT',
      'MONGODB_UNSAFE_ENABLE_SCAVENGE',
    ]) {
      process.env[flag] = 'true';
      assert.throws(
        () => appendOnlyChannelOptions(),
        /requires Mongo transactional write authorization/,
      );
      delete process.env[flag];
    }
  } finally {
    process.env = old;
  }
});
