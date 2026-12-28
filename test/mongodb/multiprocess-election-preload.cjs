// Test-only process-local instrumentation. It never changes append results.
/* eslint-disable @typescript-eslint/no-require-imports, @typescript-eslint/unbound-method */
require('./contention-process-preload.cjs');
const { MongoEventStoreService } =
  /** @type {typeof import('../../src/mongodb/mongodb-event-store.service')} */ (
    require('../../dist/mongodb/mongodb-event-store.service.js')
  );
const original = MongoEventStoreService.prototype.append;

/** @type {Set<string>} */
const active = new Set();

/** @param {{ kind?: string, id: string }} message */
function onMessage(message) {
  if (message?.kind === 'backend-check') {
    process.send?.({
      kind: 'backend-check',
      id: message.id,
      active: active.has(message.id),
    });
  }
}

process.on('message', onMessage);

MongoEventStoreService.prototype.append = async function (messages, ...args) {
  const options = messages.find((m) => m.options)?.options;
  const stream = options?.streamIdentifier?.streamName;
  const ids = messages.flatMap((m) =>
    m.proposedMessage?.id?.string ? [m.proposedMessage.id.string] : [],
  );
  /** @param {'begin' | 'settled'} phase */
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
