import { ChangeStream, Db, Document, Timestamp } from 'mongodb';

type Waiter = { reject: (error: unknown) => void; resolve: () => void };
const PHASE_TIMEOUT = 1000;
const RETRIES = 3;
const BACKOFF = 50;
const HEALTHY_STREAM_MS = 30_000;
// Leave time within lifecycle shutdown for cursor and client close after idle getMore.
const MAX_AWAIT_MS = 250;
const POLL_TIMEOUT_MS = 60_000;

/** A wake-up hint; subscription positions remain the authoritative cursors. */
export class MongoSubscriptionNotifier {
  private changeStream?: ChangeStream<Document>;
  private consumeTask?: Promise<void>;
  private startTask?: Promise<void>;
  private recoveryTask?: Promise<void>;
  private closeTask?: Promise<void>;
  private streamCloseTask?: Promise<void>;
  private pendingPoll?: Promise<unknown>;
  private readonly pendingHellos = new Set<Promise<void>>();
  private readonly abort = new AbortController();
  private failure?: Error;
  private closed = false;
  private version = 0;
  private recoveryAttempts = 0;
  private readonly waiters = new Set<Waiter>();

  start(db: Db): Promise<void> {
    if (this.closed) {
      return Promise.reject(
        new Error('MongoDB subscription notifier is closed'),
      );
    }

    if (this.startTask) {
      return this.startTask;
    }

    this.startTask = this.open(db, false);

    return this.startTask;
  }

  private async open(db: Db, recovery: boolean): Promise<void> {
    const helloTask = Promise.resolve().then(() => {
      if (this.closed) {
        throw new Error('MongoDB subscription notifier is closed');
      }

      return db.command({ hello: 1 });
    });
    const owned = helloTask.then(
      () => {},
      () => {},
    );

    this.pendingHellos.add(owned);
    void owned.then(() => this.pendingHellos.delete(owned));
    const hello: Document = await this.bounded(
      helloTask,
      'MongoDB hello timed out',
    );

    if (this.closed) {
      throw new Error('MongoDB subscription notifier is closed');
    }

    const operationTime: unknown = hello.operationTime;

    if (!(operationTime instanceof Timestamp)) {
      throw new Error(
        'MongoDB did not provide an operation time for subscription change streams',
      );
    }

    const stream = db.watch(
      [
        {
          $match: {
            'ns.coll': { $in: ['stream_events', 'streams', 'retention'] },
          },
        },
      ],
      { startAtOperationTime: operationTime, maxAwaitTimeMS: MAX_AWAIT_MS },
    );

    this.changeStream = stream;
    this.streamCloseTask = undefined;
    this.consumeTask = this.consume(db, stream);

    if (recovery) {
      this.version += 1;
      this.resolveWaiters();
    }
  }

  observe(): number {
    return this.version;
  }

  waitForChange(observedVersion: number): Promise<void> {
    if (this.failure !== undefined) {
      return Promise.reject(this.failure);
    }

    if (this.closed || this.version !== observedVersion) {
      return Promise.resolve();
    }

    return new Promise<void>((resolve, reject) => {
      this.waiters.add({ resolve, reject });
    });
  }

  close(): Promise<void> {
    if (this.closeTask) {
      return this.closeTask;
    }

    this.closed = true;
    this.abort.abort();
    this.resolveWaiters();
    const streamClose = this.closeStream();

    this.closeTask = (async () => {
      // Await everything even when a close fails, preserving the close error.
      const results = await Promise.allSettled([
        streamClose,
        this.startTask,
        this.recoveryTask,
        this.consumeTask,
        ...this.pendingHellos,
      ]);

      if (results[0].status === 'rejected') {
        throw results[0].reason;
      }
    })();

    return this.closeTask;
  }

  private closeStream(): Promise<void> {
    if (!this.streamCloseTask) {
      const stream = this.changeStream;

      this.streamCloseTask = stream
        ? Promise.resolve().then(async () => {
            await this.pendingPoll?.catch(() => {});
            await stream.close();
          })
        : Promise.resolve();
      // The task is retained, including rejection, until lifecycle shutdown.
      void this.streamCloseTask.catch(() => {});
    }

    return this.streamCloseTask;
  }

  private async consume(db: Db, stream: ChangeStream<Document>): Promise<void> {
    let error: unknown = new Error('MongoDB change stream ended unexpectedly');
    // Measure uninterrupted time without a terminal result, not watch() success.
    // This is a stability heuristic: an idle/lazy driver stream isn't proof of
    // server health. Checking on termination avoids a timer that could outlive it.
    const openedAt = performance.now();

    try {
      while (!this.closed) {
        const poll = Promise.resolve().then(() => stream.tryNext());

        this.pendingPoll = poll;
        let settled = false;

        void poll.then(
          () => {
            settled = true;

            if (this.pendingPoll === poll) {
              this.pendingPoll = undefined;
            }
          },
          () => {
            settled = true;

            if (this.pendingPoll === poll) {
              this.pendingPoll = undefined;
            }
          },
        );
        let change: Document | null;

        try {
          change = await this.bounded(
            poll,
            'MongoDB change stream poll timed out',
            POLL_TIMEOUT_MS,
          );
        } catch (caught) {
          if (!settled) {
            // The driver still owns its cursor: fail closed, do not reopen.
            if (!this.closed) {
              this.fail(caught);
              // closeStream waits for the actual poll, including late rejection.
              void this.closeStream();
            }

            return;
          }

          throw caught;
        }

        if (this.closed || this.changeStream !== stream) {
          return;
        }

        if (change === null) {
          if (stream.closed) {
            break;
          }

          continue;
        }

        this.recoveryAttempts = 0;
        this.version += 1;
        this.resolveWaiters();
      }
    } catch (caught) {
      error = caught;
    }

    if (this.closed || this.changeStream !== stream) {
      return;
    }

    if (performance.now() - openedAt >= HEALTHY_STREAM_MS) {
      this.recoveryAttempts = 0;
    }

    this.recoveryTask = this.recover(db, error);
    void this.recoveryTask.catch(() => {});
  }

  private async recover(db: Db, cause: unknown): Promise<void> {
    try {
      await this.bounded(
        this.closeStream(),
        'MongoDB change stream close timed out',
      );

      if (this.closed) {
        return;
      }

      while (this.recoveryAttempts < RETRIES) {
        if (this.recoveryAttempts > 0) {
          await this.delay(BACKOFF);

          if (this.closed) {
            return;
          }
        }

        this.recoveryAttempts += 1;

        try {
          await this.open(db, true);

          return;
        } catch (error) {
          if (this.closed) {
            return;
          }

          cause = error;

          // A timed-out hello remains owned: do not overlap an unknown operation.
          if (this.pendingHellos.size) {
            break;
          }
        }
      }
    } catch (error) {
      cause = error;
    }

    if (!this.closed) {
      this.fail(cause);
    }
  }

  private fail(cause: unknown): void {
    this.failure =
      cause instanceof Error
        ? cause
        : new Error('MongoDB change stream failed');

    for (const waiter of this.waiters) {
      waiter.reject(this.failure);
    }

    this.waiters.clear();
  }

  private async bounded<T>(
    task: Promise<T>,
    message: string,
    timeout = PHASE_TIMEOUT,
  ): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    let cancel: (() => void) | undefined;

    try {
      return await Promise.race([
        task,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error(message)), timeout);
          cancel = () =>
            reject(new Error('MongoDB subscription notifier is closed'));
          this.abort.signal.addEventListener('abort', cancel, { once: true });

          if (this.abort.signal.aborted) {
            cancel();
          }
        }),
      ]);
    } finally {
      if (timer) {
        clearTimeout(timer);
      }

      if (cancel) {
        this.abort.signal.removeEventListener('abort', cancel);
      }
    }
  }

  private async delay(ms: number): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    let cancel: (() => void) | undefined;

    try {
      await new Promise<void>((resolve) => {
        timer = setTimeout(resolve, ms);
        cancel = resolve;
        this.abort.signal.addEventListener('abort', cancel, { once: true });

        if (this.abort.signal.aborted) {
          cancel();
        }
      });
    } finally {
      if (timer) {
        clearTimeout(timer);
      }

      if (cancel) {
        this.abort.signal.removeEventListener('abort', cancel);
      }
    }
  }

  private resolveWaiters(): void {
    for (const waiter of this.waiters) {
      waiter.resolve();
    }

    this.waiters.clear();
  }
}
