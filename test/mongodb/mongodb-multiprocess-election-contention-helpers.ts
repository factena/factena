import { ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { EventEmitter } from 'node:events';
import { BSON, CommandStartedEvent, MongoClient } from 'mongodb';

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function mongoMessage(message: unknown): {
  name: string;
  event: unknown;
} {
  if (
    !isRecord(message) ||
    message.kind !== 'mongo' ||
    (message.name !== 'commandStarted' &&
      message.name !== 'commandSucceeded' &&
      message.name !== 'commandFailed') ||
    typeof message.payload !== 'string'
  ) {
    throw new Error('invalid MongoDB IPC message');
  }

  const event: unknown = BSON.EJSON.parse(message.payload);

  if (
    !isRecord(event) ||
    typeof event.requestId !== 'number' ||
    (message.name === 'commandStarted' &&
      (typeof event.commandName !== 'string' || !isRecord(event.command))) ||
    (message.name === 'commandFailed' && typeof event.serverError !== 'boolean')
  ) {
    throw new Error('invalid MongoDB IPC event');
  }

  return { name: message.name, event };
}

// A timeout bounds the wait, not the underlying operation; the owned container
// is stopped even when a driver promise remains pending.
export async function bounded<T>(
  promise: Promise<T>,
  label: string,
  ms = 10000,
): Promise<T> {
  let timer: NodeJS.Timeout | undefined;

  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
      }),
    ]);
  } finally {
    if (timer) {
      clearTimeout(timer);
    }
  }
}

export async function collect(errors: unknown[], action: () => unknown) {
  try {
    await action();
  } catch (error) {
    errors.push(error);
  }
}

export function throwErrors(errors: unknown[]) {
  if (errors.length === 1) {
    throw errors[0];
  }

  if (errors.length > 1) {
    console.error('test and cleanup errors', errors);
    throw new AggregateError(errors, 'test and/or cleanup failed');
  }
}

export function serverGate(
  source: EventEmitter,
  appName: string,
  observer: MongoClient,
) {
  let op: { requestId: number; lsid: unknown; txnNumber: unknown } | undefined;

  const started = (e: CommandStartedEvent) => {
    if (
      !op &&
      ((e.commandName === 'findAndModify' &&
        e.command.findAndModify === 'counters') ||
        (e.commandName === 'update' && e.command.update === 'counters'))
    ) {
      op = {
        requestId: e.requestId,
        lsid: e.command.lsid,
        txnNumber: e.command.txnNumber,
      };
    }
  };

  let replied = false;

  const reply = (
    e: { requestId: number; serverError?: boolean },
    failed: boolean,
  ) => {
    if (op && e.requestId === op.requestId && (!failed || e.serverError)) {
      replied = true;
    }
  };

  const succeeded = (e: { requestId: number }) => reply(e, false);
  const failed = (e: { requestId: number; serverError?: boolean }) =>
    reply(e, true);

  source.on('commandStarted', started);
  source.on('commandSucceeded', succeeded);
  source.on('commandFailed', failed);

  return {
    async wait() {
      const until = Date.now() + 10000;

      while (Date.now() < until) {
        if (replied) {
          return 'serverReply';
        }

        if (op) {
          const operations = await observer
            .db('admin')
            .aggregate<{
              clientMetadata?: { application?: { name?: string } };
              command?: { lsid?: unknown; txnNumber?: unknown };
            }>([
              { $currentOp: { allUsers: true, localOps: true } },
              {
                $match: {
                  $or: [
                    { 'command.findAndModify': 'counters' },
                    { 'command.update': 'counters' },
                  ],
                },
              },
            ])
            .toArray();

          if (
            operations.some(
              (x) =>
                x.clientMetadata?.application?.name === appName &&
                BSON.EJSON.stringify(x.command?.lsid) ===
                  BSON.EJSON.stringify(op?.lsid) &&
                BSON.EJSON.stringify(x.command?.txnNumber) ===
                  BSON.EJSON.stringify(op?.txnNumber),
            )
          ) {
            return 'currentOp';
          }
        }

        await new Promise((r) => setTimeout(r, 10));
      }

      throw new Error('competing counter command did not reach server');
    },
    close() {
      source.off('commandStarted', started);
      source.off('commandSucceeded', succeeded);
      source.off('commandFailed', failed);
    },
  };
}

export type Outcome = {
  value?: {
    nextExpectedRevision: bigint;
    position: { commit: bigint; prepare: bigint };
  };
  error?: { wrongExpectedVersion: boolean; message: string };
};
export const runWorkerAppend = (
  workers: ChildProcess[],
  stream: string,
  events: { id: string }[],
  round: number,
  i: number,
): Promise<Outcome> =>
  new Promise((resolve, reject) => {
    const worker = workers[i];
    const id = randomUUID();

    const onMessage = (message: unknown) => {
      worker.off('message', onMessage);

      try {
        if (
          !isRecord(message) ||
          message.kind !== 'result' ||
          message.id !== id
        ) {
          throw new Error('invalid worker IPC result');
        }

        if (
          isRecord(message.error) &&
          message.value === undefined &&
          typeof message.error.wrongExpectedVersion === 'boolean' &&
          typeof message.error.message === 'string'
        ) {
          resolve({
            error: {
              wrongExpectedVersion: message.error.wrongExpectedVersion,
              message: message.error.message,
            },
          });

          return;
        }

        if (
          message.error !== undefined ||
          !isRecord(message.value) ||
          !isRecord(message.value.position) ||
          typeof message.value.nextExpectedRevision !== 'string' ||
          typeof message.value.position.commit !== 'string' ||
          typeof message.value.position.prepare !== 'string' ||
          !/^\d+$/.test(message.value.nextExpectedRevision) ||
          !/^\d+$/.test(message.value.position.commit) ||
          !/^\d+$/.test(message.value.position.prepare)
        ) {
          throw new Error('invalid worker IPC outcome');
        }

        resolve({
          value: {
            nextExpectedRevision: BigInt(message.value.nextExpectedRevision),
            position: {
              commit: BigInt(message.value.position.commit),
              prepare: BigInt(message.value.position.prepare),
            },
          },
        });
      } catch (error) {
        reject(new Error('worker IPC failure', { cause: error }));
      }
    };

    worker.on('message', onMessage);
    worker.send(
      {
        kind: 'append',
        id,
        stream,
        event: { id: events[i].id, data: { round, writer: i } },
        revision: round,
      },
      (error) => {
        if (error) {
          reject(error);
        }
      },
    );
  });
