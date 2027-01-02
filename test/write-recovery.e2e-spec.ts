import { registerWriteRecovery } from './contracts/suites/write-recovery.contract';
import { setupWriteProcesses } from './contracts/write-processes';

jest.setTimeout(90000);

for (const backend of ['postgres', 'mongodb'] as const) {
  registerWriteRecovery(
    backend,
    () => setupWriteProcesses(backend),
    (mode, amount) => {
      // The regression profile pins each known conflict, not a choice between ACK and conflict.
      if (process.env.BR02_ACCEPTANCE === '1') {
        return 'ack';
      }

      if (backend === 'postgres') {
        return 'conflict';
      }

      return mode === 'NO_STREAM' && amount !== 100 ? 'conflict' : 'ack';
    },
  );
}
