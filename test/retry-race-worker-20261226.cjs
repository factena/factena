// CommonJS is required for this worker's .cjs entry point.
// oxlint-disable-next-line typescript/no-require-imports
const threads = require('node:worker_threads');
const parentPort = threads.parentPort;
// oxlint-disable-next-line typescript/no-require-imports
const { KurrentDBClient, jsonEvent } = require('@kurrent/kurrentdb-client');
/** @type {{ address: string, label: string }} */
const workerData = /** @type {{ address: string, label: string }} */ (
  threads.workerData
);
const client = KurrentDBClient.connectionString([
  `kurrentdb://${workerData.address}?tls=false`,
]);

/** @param {{ stop?: boolean, ids: string[], stream: string }} m */
async function handleMessage(m) {
  if (m.stop) {
    await client.dispose();
    parentPort.postMessage({ stopped: true });

    return;
  }

  try {
    const events = m.ids.map((id, n) =>
      jsonEvent({ id, type: 'race', data: { label: workerData.label, n } }),
    );
    const r = await client.appendToStream(m.stream, events, {
      streamState: 0n,
      deadline: 5000,
    });

    parentPort.postMessage({ result: `ok:${r.nextExpectedRevision}` });
  } catch (e) {
    parentPort.postMessage({ result: e?.constructor?.name || 'unknown' });
  }
}

parentPort.on(
  'message',
  (/** @type {{ stop?: boolean, ids: string[], stream: string }} */ m) => {
    void handleMessage(m);
  },
);
parentPort.postMessage({ ready: true });
