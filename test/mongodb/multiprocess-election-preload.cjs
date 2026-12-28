// Test-only process-local instrumentation. It never changes append results.
/* eslint-disable @typescript-eslint/no-require-imports, @typescript-eslint/unbound-method, @typescript-eslint/no-unsafe-assignment */
require('./contention-process-preload.cjs');
const {
  MongoEventStoreService,
} = require('../../dist/mongodb/mongodb-event-store.service.js');
const original = MongoEventStoreService.prototype.append;

const active = new Set();

process.on('message', (message) => {
  if (message?.kind === 'backend-check') {
    process.send?.({
      kind: 'backend-check',
      id: message.id,
      active: active.has(message.id),
    });
  }
});

MongoEventStoreService.prototype.append = async function (messages, ...args) {
  const options = messages.find((m) => m.options)?.options;
  const stream = options?.streamIdentifier?.streamName;
  const ids = messages.flatMap((m) =>
    m.proposedMessage?.id?.string ? [m.proposedMessage.id.string] : [],
  );
  const report = (phase) =>
    process.send?.({
      kind: 'backend',
      phase,
      stream: Buffer.from(stream || []).toString(),
      ids,
    });

  ids.forEach((id) => active.add(id));
  report('begin');

  try {
    return await original.call(this, messages, ...args);
  } finally {
    ids.forEach((id) => active.delete(id));
    report('settled');
  }
};
