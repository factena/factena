/* oxlint-disable typescript/no-require-imports, typescript/no-unsafe-assignment, typescript/no-unsafe-call, typescript/no-unsafe-member-access, typescript/no-unsafe-return -- Test-only CommonJS preload wraps a private compiled notifier method. */
'use strict';

// Test-only preload: reject the real notifier's pending iterator on SIGUSR2.
// This models a terminal consume error, not a network fault or election.
const { MongoSubscriptionNotifier } = require('../../dist/mongodb/mongodb-subscription-notifier');
const original = MongoSubscriptionNotifier.prototype.consume;

MongoSubscriptionNotifier.prototype.consume = function (stream) {
  let rejectFailure;
  const failure = new Promise((_, reject) => { rejectFailure = reject; });

  process.once('SIGUSR2', () => {
    console.log('TEST_INJECT_TERMINAL_NOTIFIER_FAILURE');
    rejectFailure(new Error('test-only terminal notifier failure'));
  });
  const wrapped = {
    [Symbol.asyncIterator]() {
      const iterator = stream[Symbol.asyncIterator]();

      return {
        next: () => Promise.race([iterator.next(), failure]),
        return: () => iterator.return(),
      };
    },
  };

  return original.call(this, wrapped);
};
