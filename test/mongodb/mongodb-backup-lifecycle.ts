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

// A start is owned before it runs; timeout only bounds the wait, not ownership.
export class ResourceTracker {
  closing = false;
  private entries: Array<{
    label: string;
    done: Promise<void>;
    close: () => void;
  }> = [];

  private errors: unknown[] = [];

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

    const done = started
      .then(async (resource) => {
        await closeRequested;
        await dispose(resource);
      })
      .catch((error: unknown) => {
        this.errors.push(error);
      });

    this.entries.push({ label, done, close: release });
    begin();

    return started.then((resource) => {
      this.assertOpen();

      return resource;
    });
  }

  failures() {
    return [...this.errors];
  }

  async drained() {
    await Promise.all(this.entries.map((entry) => entry.done));
  }

  async close(timeout: number) {
    this.closing = true;

    for (const entry of [...this.entries].reverse()) {
      entry.close();
    }

    const pending = new Set(this.entries);
    const waits = this.entries.map((entry) =>
      entry.done.then(() => {
        pending.delete(entry);
      }),
    );
    let timer: NodeJS.Timeout | undefined;

    try {
      await Promise.race([
        Promise.all(waits),
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () =>
              reject(
                new Error(
                  `cleanup unconfirmed after ${timeout}ms: ${[...pending].map((entry) => entry.label).join(', ')}`,
                ),
              ),
            timeout,
          );
        }),
      ]);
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
