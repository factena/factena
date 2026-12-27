'use strict';
// Test-only polling boundary fault after a real change has been consumed.
// This models a terminal consumption error, not a network fault or election.
// CommonJS preload must patch the driver synchronously before the application starts.
// eslint-disable-next-line typescript/no-require-imports
const { Db } = require('mongodb');
// The original method is invoked with the receiving Db instance below.
// eslint-disable-next-line typescript/unbound-method
const watch = Db.prototype.watch;
let count = 0;
let firstClosed = false;

let released = false;

process.once('SIGUSR1', () => {
  released = true;
  console.log('TEST_RECOVERY_RELEASED');
});

Db.prototype.watch = function (...args) {
  const stream = watch.apply(this, args);
  const first = count++ === 0;
  let armed = false;

  if (first) {
    process.once('SIGUSR2', () => {
      armed = true;
      console.log('TEST_NOTIFIER_FAILURE_ARMED');
    });
    const close = stream.close.bind(stream);

    stream.close = async (...closeArgs) => {
      await close(...closeArgs);
      firstClosed = true;
      console.log('TEST_NOTIFIER_FIRST_CLOSED');
    };

    console.log('TEST_NOTIFIER_ARMED');
  } else {
    console.log(`TEST_NOTIFIER_REOPEN_GATED index=${count} firstClosed=${firstClosed}`);
  }

  const tryNext = stream.tryNext.bind(stream);

  stream.tryNext = async (...nextArgs) => {
    if (!first && !released) {
      // An intentionally pending poll would trip the notifier watchdog.
      // Return empty polls until released, without opening the native cursor.
      await new Promise((resolve) => setTimeout(resolve, 25));

      return null;
    }

    const change = await tryNext(...nextArgs);

    if (first && armed && change !== null) {
      armed = false;
      console.log('TEST_NOTIFIER_FAILURE_INJECTED_AFTER_CHANGE');
      throw new Error('test-only terminal notifier failure');
    }

    return change;
  };

  return stream;
};
