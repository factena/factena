'use strict';
const assert = require('node:assert/strict');
const { test } = require('node:test');
const { check, jestCases, nodeCases } = require('./check-test-matrix.cjs');
const key = 'read > visible';
const file = 'test/streams.e2e-spec.ts';
const row = { ancestorTitles: ['read'], title: 'visible', status: 'passed' };
const report = (...rows) => ({
  success: true,
  testResults: [{ name: file, assertionResults: rows }],
});

test('requires exact case paths, not just totals', () => {
  const expected = { [file]: [key] };

  check(expected, jestCases(report(row)));
  assert.throws(() => check(expected, {}), /missing/);
  assert.throws(
    () =>
      check(expected, jestCases(report({ ...row, ancestorTitles: ['wrong'] }))),
    /missing/,
  );
  assert.throws(
    () => check(expected, jestCases(report(row, row))),
    /duplicate/,
  );
  assert.throws(
    () =>
      check(expected, jestCases(report(row, { ...row, title: 'unexpected' }))),
    /extra/,
  );
  assert.throws(
    () => jestCases(report({ ...row, status: 'pending' })),
    /pending/,
  );
  assert.throws(() => jestCases({ success: false }), /failed/);
});

test('node skips require a specific exception; unexpected passes also change the inventory', () => {
  const expected = { cli: ['passed: read', 'skipped: live'] };

  check(expected, { cli: nodeCases('✔ read (1.2ms)\n﹣ live (0.1ms) # SKIP') });
  assert.throws(
    () =>
      check(expected, { cli: nodeCases('﹣ read (1ms) # SKIP\n✔ live (1ms)') }),
    /missing/,
  );
});
