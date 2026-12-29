import { Writable } from 'node:stream';

// Install immediately after spawn: a failed pipe can emit an error independently
// of a write callback, including while the caller is awaiting another barrier.
export function supervisorInput(stream: Writable) {
  let failure: Error | undefined;

  stream.on('error', (error: Error) => {
    failure = error;
  });

  return {
    error: () => failure,

    async write(command: string, timeout: number) {
      if (failure) {
        throw failure;
      }

      let timer: NodeJS.Timeout | undefined;

      try {
        await Promise.race([
          new Promise<void>((resolve, reject) => {
            stream.write(command, (error?: Error | null) =>
              error ? reject(error) : resolve(),
            );
          }),
          new Promise<never>((_, reject) => {
            timer = setTimeout(
              () => reject(new Error('supervisor stdin timed out')),
              timeout,
            );
          }),
        ]);
      } finally {
        if (timer) {
          clearTimeout(timer);
        }
      }

      const current = failure as Error | undefined;

      if (current) {
        throw current;
      }
    },
  };
}

// Startup failures are safe to release only after their partial resource closes.
export async function cleanupFailedStartup(
  error: unknown,
  close: () => unknown,
): Promise<never> {
  try {
    await close();
  } catch (cleanupError) {
    throw Object.assign(
      new AggregateError([error, cleanupError], 'startup cleanup unconfirmed'),
      {
        cleanupUnconfirmed: true,
      },
    );
  }

  throw error;
}

// A start is owned before it runs; timeout only bounds the wait, not ownership.
export class ResourceTracker {
  closing = false;
  private entries: Array<{
    label: string;
    done: Promise<void>;
    close: () => void;
  }> = [];

  private errors: unknown[] = [];
  private closingWork?: Promise<void>;
  private operations = new Map<Promise<void>, string>();

  assertOpen() {
    if (this.closing) {
      throw new Error('fixture is closing');
    }
  }

  start<T>(
    label: string,
    create: () => T | Promise<T>,
    dispose: (resource: T) => unknown,
  ): Promise<T> {
    this.assertOpen();
    let release!: () => void;
    const closeRequested = new Promise<void>((resolve) => {
      release = resolve;
    });
    // Register before invoking create, even if it resolves synchronously.
    let begin!: () => void;
    const started = new Promise<T>((resolve, reject) => {
      begin = () => {
        try {
          resolve(create());
        } catch (error) {
          reject(error instanceof Error ? error : new Error(String(error)));
        }
      };
    });

    const done = started.then(
      async (resource) => {
        await closeRequested;

        try {
          await dispose(resource);
        } catch (error) {
          this.errors.push(error);
          throw error;
        }
      },
      (error: unknown) => {
        this.errors.push(error);

        if (
          error instanceof AggregateError &&
          'cleanupUnconfirmed' in error &&
          error.cleanupUnconfirmed === true
        ) {
          throw error;
        }
      },
    );

    void done.catch(() => undefined);

    this.entries.push({ label, done, close: release });
    begin();

    return started.then((resource) => {
      this.assertOpen();

      return resource;
    });
  }

  operation<T>(label: string, run: () => Promise<T>): Promise<T> {
    this.assertOpen();
    let finish!: () => void;
    const done = new Promise<void>((resolve) => {
      finish = resolve;
    });

    this.operations.set(done, label);
    let result: Promise<T>;

    try {
      result = Promise.resolve(run());
    } catch (error) {
      result = Promise.reject(
        error instanceof Error ? error : new Error(String(error)),
      );
    }

    return result.finally(() => {
      this.operations.delete(done);
      finish();
    });
  }

  failures() {
    return [...this.errors];
  }

  async drained() {
    await this.closingWork;
  }

  async close(timeout: number) {
    this.closing = true;

    if (!this.closingWork) {
      let previous: Promise<void> = Promise.all(this.operations.keys()).then(
        () => undefined,
      );

      for (const entry of [...this.entries].reverse()) {
        previous = previous.then(async () => {
          entry.close();
          await entry.done;
        });
      }

      this.closingWork = previous;
      void previous.catch(() => undefined);
    }

    const pending = new Set(this.entries);

    for (const entry of this.entries) {
      void entry.done.then(
        () => pending.delete(entry),
        () => undefined,
      );
    }

    let timer: NodeJS.Timeout | undefined;

    try {
      await Promise.race([
        this.closingWork,
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () =>
              reject(
                new Error(
                  `cleanup unconfirmed after ${timeout}ms: ${[...this.operations.values(), ...[...pending].map((entry) => entry.label)].join(', ')}`,
                ),
              ),
            timeout,
          );
        }),
      ]);
    } catch (error) {
      if (this.errors.length) {
        throw new AggregateError(
          [error],
          `cleanup failed; unconfirmed: ${[...pending].map((entry) => entry.label).join(', ')}`,
        );
      }

      throw error;
    } finally {
      if (timer) {
        clearTimeout(timer);
      }
    }

    if (this.errors.length) {
      throw new AggregateError(this.errors, 'resource cleanup/start failed');
    }
  }
}
