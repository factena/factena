// Test-only instrumentation: report driver commands; server currentOp is the authority.
// CommonJS is required for the Node preload.
// eslint-disable-next-line @typescript-eslint/no-require-imports
const { MongoClient, MongoServerError, BSON } = require('mongodb');
const original = /** @type {typeof MongoClient.prototype.connect} */ (
  Object.getOwnPropertyDescriptor(MongoClient.prototype, 'connect').value
);

// Let the adapter's own shutdown handlers run if its test parent disappears.
process.once('disconnect', () => {
  process.kill(process.pid, 'SIGTERM');
});

MongoClient.prototype.connect = function (...args) {
  if (!this.__contentionMonitoring) {
    this.__contentionMonitoring = true;

    for (const name of [
      'commandStarted',
      'commandSucceeded',
      'commandFailed',
    ]) {
      this.on(name, (/** @type {import('mongodb').CommandStartedEvent | import('mongodb').CommandSucceededEvent | import('mongodb').CommandFailedEvent} */ event) => {
        if (process.send) {
          process.send({
            kind: 'mongo',
            name,
            payload: BSON.EJSON.stringify({
              requestId: event.requestId,
              commandName: event.commandName,
              command: 'command' in event ? event.command : undefined,
              serverError: 'failure' in event && event.failure instanceof MongoServerError,
            }),
          });
        }
      });
    }
  }

  return original.apply(this, args);
};
