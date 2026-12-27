import { Db, Document, MongoClient, Timestamp } from 'mongodb';
import { MongoSubscriptionNotifier } from './mongodb-subscription-notifier';

class FakeChangeStream {
  private readonly changes: Document[] = [];
  closed = false;
  private wake?: () => void;
  private failure?: Error;

  fail(error: Error): void {
    this.failure = error;
    this.wake?.();
  }

  end(): void {
    this.closed = true;
    this.wake?.();
  }

  push(change: Document): void {
    this.changes.push(change);
    this.wake?.();
  }

  close(): Promise<void> {
    this.closed = true;
    this.wake?.();

    return Promise.resolve();
  }

  async tryNext(): Promise<Document | null> {
    if (!this.closed && !this.failure && this.changes.length === 0) {
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, 1000);

        this.wake = () => {
          clearTimeout(timer);
          resolve();
        };
      });
      this.wake = undefined;
    }

    if (this.failure) {
      throw this.failure;
    }

    return this.changes.shift() ?? null;
  }
}

function createFixture(): {
  changeStream: FakeChangeStream;
  db: Db;
  watch: jest.Mock;
} {
  const changeStream = new FakeChangeStream();
  const watch = jest.fn().mockReturnValue(changeStream);
  const db = {
    command: jest.fn().mockResolvedValue({
      operationTime: new Timestamp({ t: 1, i: 1 }),
    }),
    watch,
  } as unknown as Db;

  return { changeStream, db, watch };
}

test('uses one database change stream to wake subscription waiters', async () => {
  const { changeStream, db, watch } = createFixture();
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  const observed = notifier.observe();
  const waiting = notifier.waitForChange(observed);

  changeStream.push({ operationType: 'insert' });
  await waiting;

  expect(notifier.observe()).toBe(observed + 1);
  expect(watch).toHaveBeenCalledWith(
    [
      {
        $match: {
          'ns.coll': {
            $in: ['stream_events', 'streams', 'retention'],
          },
        },
      },
    ],
    {
      startAtOperationTime: new Timestamp({ t: 1, i: 1 }),
      maxAwaitTimeMS: 250,
    },
  );
  await notifier.close();
});

test('does not miss a change that arrives before the waiter is registered', async () => {
  const { changeStream, db } = createFixture();
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  const observed = notifier.observe();

  changeStream.push({ operationType: 'insert' });
  await new Promise<void>((resolve) => setImmediate(resolve));

  await expect(notifier.waitForChange(observed)).resolves.toBeUndefined();
  await notifier.close();
});

test('terminal driver failure also rejects future waiters until the adapter restarts', async () => {
  const { changeStream, db, watch } = createFixture();
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  const error = new Error('injected terminal change-stream failure');
  const waiting = notifier.waitForChange(notifier.observe());

  (db.command as jest.Mock).mockRejectedValue(error);
  changeStream.fail(error);
  await expect(waiting).rejects.toBe(error);
  expect((db.command as jest.Mock).mock.calls).toHaveLength(4);
  await notifier.start(db);
  expect(watch).toHaveBeenCalledTimes(1);
  await expect(notifier.waitForChange(notifier.observe())).rejects.toBe(error);
  await expect(notifier.waitForChange(notifier.observe())).rejects.toBe(error);
  await notifier.close();
});

test('reopens after terminal failure and wakes existing and new waiters', async () => {
  const { changeStream, db, watch } = createFixture();
  const replacement = new FakeChangeStream();

  watch.mockReturnValueOnce(changeStream).mockReturnValueOnce(replacement);
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  const waiting = notifier.waitForChange(notifier.observe());

  changeStream.fail(new Error('injected terminal change-stream failure'));
  await expect(waiting).resolves.toBeUndefined();
  expect(watch).toHaveBeenCalledTimes(2);
  const next = notifier.waitForChange(notifier.observe());

  replacement.push({ operationType: 'insert' });
  await expect(next).resolves.toBeUndefined();
  await notifier.close();
});

test('closing releases idle subscription waiters', async () => {
  const { db } = createFixture();
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  const waiting = notifier.waitForChange(notifier.observe());

  await notifier.close();

  await expect(waiting).resolves.toBeUndefined();
});

test('normal completion recovers and sends a synthetic wake', async () => {
  const { changeStream, db, watch } = createFixture();

  watch
    .mockReturnValueOnce(changeStream)
    .mockReturnValueOnce(new FakeChangeStream());
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  const waiting = notifier.waitForChange(notifier.observe());

  changeStream.end();
  await expect(waiting).resolves.toBeUndefined();
  expect(watch).toHaveBeenCalledTimes(2);
  await notifier.close();
});

test('driver iterator hides a terminal error while its internal close is pending', async () => {
  const client = new MongoClient('mongodb://127.0.0.1:27017');
  const stream = client.db('test').watch();
  // Exercise the installed driver's real ChangeStream.next/async iterator. Only
  // the cursor I/O is controlled: next fails and driver-internal close stalls.
  const cursor = (
    stream as unknown as {
      cursor: { tryNext: () => Promise<unknown>; close: () => Promise<void> };
    }
  ).cursor;
  const error = new Error('terminal cursor failure');
  let release!: () => void;
  const cleanup = new Promise<void>((resolve) => {
    release = resolve;
  });

  jest.spyOn(cursor, 'tryNext').mockRejectedValue(error);
  jest.spyOn(cursor, 'close').mockReturnValue(cleanup);
  const events: string[] = [];

  stream.on('error', () => events.push('error'));
  stream.on('close', () => events.push('close'));
  const { db, watch } = createFixture();

  watch.mockReturnValue(stream);
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  let waiterSettled = false;
  const waiter = notifier.waitForChange(notifier.observe()).finally(() => {
    waiterSettled = true;
  });

  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(cursor.close).toHaveBeenCalled();
  expect(events).toEqual([]);
  expect(waiterSettled).toBe(false);
  const shutdown = notifier.close();
  let shutdownSettled = false;

  void shutdown.then(() => {
    shutdownSettled = true;
  });
  await waiter;
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(shutdownSettled).toBe(false);
  release();
  await shutdown;
  await client.close();
});

test('a stuck driver poll fails closed and remains owned until it settles', async () => {
  jest.useFakeTimers();
  const client = new MongoClient('mongodb://127.0.0.1:27017');
  const stream = client.db('test').watch();
  const cursor = (
    stream as unknown as {
      cursor: { tryNext: () => Promise<unknown>; close: () => Promise<void> };
    }
  ).cursor;
  let release!: () => void;
  const cleanup = new Promise<void>((resolve) => {
    release = resolve;
  });

  jest.spyOn(cursor, 'tryNext').mockRejectedValue(new Error('cursor failed'));
  jest.spyOn(cursor, 'close').mockReturnValue(cleanup);
  const streamClose = jest.spyOn(stream, 'close');
  const { db, watch } = createFixture();

  watch.mockReturnValue(stream);
  const notifier = new MongoSubscriptionNotifier();

  try {
    await notifier.start(db);
    const result = notifier.waitForChange(notifier.observe()).then(
      () => undefined,
      (error: Error) => error,
    );

    await jest.advanceTimersByTimeAsync(60_001);
    expect((await result)?.message).toContain('poll timed out');
    await expect(notifier.waitForChange(notifier.observe())).rejects.toThrow(
      'poll timed out',
    );
    expect(watch).toHaveBeenCalledTimes(1);
    expect(cursor.close).toHaveBeenCalledTimes(1);
    // The driver's own error handler has already entered close.
    expect(streamClose).toHaveBeenCalledTimes(1);
    const shutdown = notifier.close();
    let settled = false;

    void shutdown.then(() => {
      settled = true;
    });
    await jest.advanceTimersByTimeAsync(1);
    expect(settled).toBe(false);
    release();
    await shutdown;
    expect(streamClose.mock.calls.length).toBeGreaterThan(1);
    expect(watch).toHaveBeenCalledTimes(1);
    await client.close();
  } finally {
    release();
    jest.useRealTimers();
  }
});

test('hung stream close fails waiters without reopening and shutdown retains close', async () => {
  const { changeStream, db, watch } = createFixture();
  let rejectClose!: (error: Error) => void;
  const closeError = new Error('close failed later');

  jest.spyOn(changeStream, 'close').mockImplementation(
    () =>
      new Promise<void>((_, reject) => {
        rejectClose = reject;
      }),
  );
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  const waiting = notifier.waitForChange(notifier.observe());

  changeStream.fail(new Error('stream failed'));
  await expect(waiting).rejects.toThrow('close timed out');
  expect(watch).toHaveBeenCalledTimes(1);
  const close = notifier.close();

  expect(notifier.close()).toBe(close);
  let settled = false;

  void close.catch(() => {
    settled = true;
  });
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(settled).toBe(false);
  rejectClose(closeError);
  await expect(close).rejects.toBe(closeError);
});

test('close rejection fails closed and is retained for shutdown', async () => {
  const { changeStream, db, watch } = createFixture();
  const error = new Error('close rejected');

  jest.spyOn(changeStream, 'close').mockRejectedValue(error);
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  const waiting = notifier.waitForChange(notifier.observe());

  changeStream.fail(new Error('stream failed'));
  await expect(waiting).rejects.toBe(error);
  expect(watch).toHaveBeenCalledTimes(1);
  await expect(notifier.close()).rejects.toBe(error);
});

test('retries failed hello calls before recovering', async () => {
  const { changeStream, db, watch } = createFixture();

  watch
    .mockReturnValueOnce(changeStream)
    .mockReturnValueOnce(new FakeChangeStream());
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  (db.command as jest.Mock).mockRejectedValueOnce(new Error('transient'));
  const waiting = notifier.waitForChange(notifier.observe());

  changeStream.fail(new Error('stream failed'));
  await expect(waiting).resolves.toBeUndefined();
  expect((db.command as jest.Mock).mock.calls).toHaveLength(3);
  expect(watch).toHaveBeenCalledTimes(2);
  await notifier.close();
});

test('hung hello fails waiters and remains owned through shutdown', async () => {
  const { changeStream, db, watch } = createFixture();
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  let finish!: (value: Document) => void;

  (db.command as jest.Mock).mockImplementationOnce(
    () =>
      new Promise<Document>((resolve) => {
        finish = resolve;
      }),
  );
  const waiting = notifier.waitForChange(notifier.observe());

  changeStream.fail(new Error('stream failed'));
  await expect(waiting).rejects.toThrow('hello timed out');
  const close = notifier.close();
  let settled = false;

  void close.then(() => {
    settled = true;
  });
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(settled).toBe(false);
  finish({ operationTime: new Timestamp({ t: 1, i: 1 }) });
  await close;
  expect(watch).toHaveBeenCalledTimes(1);
});

test('shutdown cancels recovery backoff and prevents another attempt', async () => {
  const { changeStream, db, watch } = createFixture();
  const notifier = new MongoSubscriptionNotifier();

  await notifier.start(db);
  let attempted!: () => void;
  const attempt = new Promise<void>((resolve) => {
    attempted = resolve;
  });

  (db.command as jest.Mock).mockImplementationOnce(() => {
    attempted();

    return Promise.reject(new Error('transient'));
  });
  const waiting = notifier.waitForChange(notifier.observe());

  changeStream.fail(new Error('stream failed'));
  await attempt;
  await notifier.close();
  await expect(waiting).resolves.toBeUndefined();
  await new Promise((resolve) => setTimeout(resolve, 100));
  expect((db.command as jest.Mock).mock.calls).toHaveLength(2);
  expect(watch).toHaveBeenCalledTimes(1);
});

test('concurrent starts share the initial hello and do not watch after shutdown', async () => {
  const { db, watch } = createFixture();
  let finish!: (value: Document) => void;

  (db.command as jest.Mock).mockImplementationOnce(
    () =>
      new Promise<Document>((resolve) => {
        finish = resolve;
      }),
  );
  const notifier = new MongoSubscriptionNotifier();
  const start = notifier.start(db);

  expect(notifier.start(db)).toBe(start);
  const rejection = expect(start).rejects.toThrow('closed');

  await new Promise<void>((resolve) => setImmediate(resolve));
  const close = notifier.close();

  finish({ operationTime: new Timestamp({ t: 1, i: 1 }) });
  await rejection;
  await close;
  expect(watch).not.toHaveBeenCalled();
  expect((db.command as jest.Mock).mock.calls).toHaveLength(1);
});

test('healthy idle polls do not fail and different changes wake without overlapping polls', async () => {
  jest.useFakeTimers();
  const { changeStream, db, watch } = createFixture();
  const original = changeStream.tryNext.bind(
    changeStream,
  ) as () => Promise<Document | null>;
  let active = 0;
  let maxActive = 0;
  const poll = jest
    .spyOn(changeStream, 'tryNext')
    .mockImplementation(async () => {
      active += 1;
      maxActive = Math.max(maxActive, active);

      try {
        return await original();
      } finally {
        active -= 1;
      }
    });
  const notifier = new MongoSubscriptionNotifier();

  try {
    await notifier.start(db);
    const observed = notifier.observe();
    const waiting = notifier.waitForChange(observed);

    await jest.advanceTimersByTimeAsync(125_000);
    expect(poll.mock.calls.length).toBeGreaterThan(100);
    expect(notifier.observe()).toBe(observed);
    changeStream.push({ operationType: 'delete' });
    await waiting;
    const next = notifier.waitForChange(notifier.observe());

    changeStream.push({ operationType: 'update', documentKey: { _id: 42 } });
    await next;
    expect(notifier.observe()).toBe(observed + 2);
    expect(maxActive).toBe(1);
    expect(watch).toHaveBeenCalledTimes(1);
  } finally {
    const close = notifier.close();

    await jest.advanceTimersByTimeAsync(1_000);
    await close;
    expect(jest.getTimerCount()).toBe(0);
    jest.useRealTimers();
  }
});

test('idle streams recover from four failures spaced beyond the healthy period', async () => {
  jest.useFakeTimers();
  const { changeStream, db, watch } = createFixture();
  const streams = [
    changeStream,
    ...Array.from({ length: 4 }, () => new FakeChangeStream()),
  ];

  watch.mockReset();

  for (const stream of streams) {
    watch.mockReturnValueOnce(stream);
  }

  const notifier = new MongoSubscriptionNotifier();

  try {
    await notifier.start(db);

    for (const stream of streams.slice(0, 4)) {
      await jest.advanceTimersByTimeAsync(30_000);
      const waiting = notifier.waitForChange(notifier.observe());
      const result = expect(waiting).resolves.toBeUndefined();

      stream.end();
      await jest.advanceTimersByTimeAsync(500);
      await result;
    }

    expect(watch).toHaveBeenCalledTimes(5);
  } finally {
    const close = notifier.close();

    await jest.advanceTimersByTimeAsync(1_000);
    await close;
    expect(jest.getTimerCount()).toBe(0);
    jest.useRealTimers();
  }
});

test('immediately ending replacement streams exhaust the recovery budget', async () => {
  jest.useFakeTimers();
  const { changeStream, db, watch } = createFixture();
  const replacements = [
    new FakeChangeStream(),
    new FakeChangeStream(),
    new FakeChangeStream(),
  ];

  watch.mockReturnValueOnce(changeStream);

  for (const stream of replacements) {
    watch.mockReturnValueOnce(stream);
  }

  const notifier = new MongoSubscriptionNotifier();

  try {
    await notifier.start(db);

    for (const stream of [changeStream, ...replacements]) {
      const waiting = notifier.waitForChange(notifier.observe());
      // Attach rejection handling before advancing the fake clock.
      const outcome = waiting.then(
        () => undefined,
        (error: Error) => error,
      );

      stream.end();
      await jest.advanceTimersByTimeAsync(500);

      if (stream === replacements[2]) {
        expect(await outcome).toEqual(
          new Error('MongoDB change stream ended unexpectedly'),
        );
      } else {
        expect(await outcome).toBeUndefined();
      }
    }

    expect(watch).toHaveBeenCalledTimes(4);
  } finally {
    await notifier.close();
    expect(jest.getTimerCount()).toBe(0);
    jest.useRealTimers();
  }
});
