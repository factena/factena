/* oxlint-disable typescript/no-require-imports, typescript/no-unsafe-assignment, typescript/no-unsafe-call, typescript/no-unsafe-member-access, typescript/no-unsafe-return -- Test-only CommonJS preload wraps the MongoDB driver. */
'use strict';

// Once armed, fail the first stream after its in-flight native poll settles,
// then fail every replacement before starting another native poll. This models
// repeated consume errors, not a network fault or election.
const { Db } = require('mongodb');
// The original method is invoked with the receiving Db instance below.
// eslint-disable-next-line typescript/unbound-method
const watch = Db.prototype.watch;
let armed = false;
let failures = 0;
let streams = 0;

function fail() {
  failures += 1;
  console.log(`TEST_INJECT_NOTIFIER_FAILURE_COUNT ${failures}`);

  return new Error('test-only terminal notifier failure');
}

process.once('SIGUSR2', () => {
  armed = true;
  console.log('TEST_INJECT_TERMINAL_NOTIFIER_FAILURE');
});

Db.prototype.watch = function (...args) {
  const stream = watch.apply(this, args);
  const first = streams++ === 0;
  const tryNext = stream.tryNext.bind(stream);

  stream.tryNext = async (...nextArgs) => {
    if (!first && armed) {
      throw fail();
    }

    const result = await tryNext(...nextArgs);

    if (armed) {
      throw fail();
    }

    return result;
  };

  return stream;
};
