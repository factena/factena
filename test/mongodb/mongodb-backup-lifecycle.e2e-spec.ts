import { PassThrough, Writable } from 'node:stream';
import { openAsBlob } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { runInNewContext } from 'node:vm';
import * as ts from 'typescript';
import {
  cleanupFailedStartup,
  ResourceTracker,
  supervisorInput,
} from './mongodb-backup-lifecycle';

describe('resource ownership', () => {
  it('retains the container when Mongo connect and startup close both fail', async () => {
    const fixture = await openAsBlob(
      new URL(
        './mongodb-backup-restore.e2e-spec.ts',
        pathToFileURL(__filename),
      ),
    );
    const source = await fixture.text();
    const file = ts.createSourceFile(
      'fixture.ts',
      source,
      ts.ScriptTarget.Latest,
      true,
    );
    let factory: ts.FunctionDeclaration | undefined;

    function visit(node: ts.Node) {
      if (ts.isFunctionDeclaration(node) && node.name?.text === 'connect') {
        factory = node;
      }

      ts.forEachChild(node, visit);
    }

    visit(file);

    if (!factory) {
      throw new Error('Mongo connect factory not found');
    }

    const tracker = new ResourceTracker();
    const startup = new Error('connect failed');
    const cleanup = new Error('close failed');
    const close = jest.fn().mockRejectedValue(cleanup);
    const dependencyClose = jest.fn();

    await tracker.start('container', () => ({}), dependencyClose);
    const connect = runInNewContext(
      ts.transpileModule(`(${factory.getText(file)})`, {
        compilerOptions: { target: ts.ScriptTarget.ES2022 },
      }).outputText,
      {
        tracker,
        uri: () => 'mongodb://localhost',
        MongoClient: class {
          connect() {
            return Promise.reject(startup);
          }

          close = close;
        },
        cleanupFailedStartup,
      },
    ) as (container: object) => Promise<unknown>;

    let failure: unknown;

    try {
      await connect({});
    } catch (error) {
      failure = error;
    }

    expect(close).toHaveBeenCalledTimes(1);
    expect(failure).toBeInstanceOf(AggregateError);
    expect((failure as AggregateError).errors).toEqual([startup, cleanup]);
    expect(failure).toHaveProperty('cleanupUnconfirmed', true);
    await expect(tracker.close(1000)).rejects.toThrow('container');
    expect(dependencyClose).not.toHaveBeenCalled();
  });

  it('waits for dependent disposal before closing its dependency', async () => {
    const tracker = new ResourceTracker();
    const closed: string[] = [];
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });

    await tracker.start(
      'dependency',
      () => 1,
      () => {
        closed.push('dependency');
      },
    );
    await tracker.start(
      'dependent',
      () => 2,
      async () => {
        await gate;
        closed.push('dependent');
      },
    );
    const closing = tracker.close(1000);

    await new Promise((resolve) => setImmediate(resolve));
    expect(closed).toEqual([]);
    release();
    await closing;
    expect(closed).toEqual(['dependent', 'dependency']);
  });

  it('does not close a dependency when dependent disposal fails', async () => {
    const tracker = new ResourceTracker();
    const closed: string[] = [];

    await tracker.start(
      'dependency',
      () => 1,
      () => {
        closed.push('dependency');
      },
    );
    await tracker.start(
      'dependent',
      () => 2,
      () => {
        throw new Error('dispose failed');
      },
    );
    await expect(tracker.close(1000)).rejects.toThrow('dependency');
    expect(closed).toEqual([]);
    await expect(tracker.drained()).rejects.toThrow();
  });

  it('retains the dependency when startup cleanup is unconfirmed', async () => {
    const tracker = new ResourceTracker();
    const startup = new Error('startup failed');
    const cleanup = new Error('startup cleanup failed');
    const closed: string[] = [];
    let failure: unknown;

    await tracker.start(
      'dependency',
      () => 1,
      () => {
        closed.push('dependency');
      },
    );

    try {
      await tracker.start(
        'app',
        () =>
          cleanupFailedStartup(startup, () => {
            throw cleanup;
          }),
        () => undefined,
      );
    } catch (error) {
      failure = error;
    }

    expect(failure).toBeInstanceOf(AggregateError);
    await expect(tracker.close(1000)).rejects.toThrow('dependency');
    expect(closed).toEqual([]);
    expect(tracker.failures()).toContain(failure);
    expect((failure as AggregateError).errors).toEqual([startup, cleanup]);
    await expect(tracker.drained()).rejects.toBe(failure);
  });

  it('releases the dependency after failed startup cleanup succeeds', async () => {
    const tracker = new ResourceTracker();
    const startup = new Error('startup failed');
    const closed: string[] = [];

    await tracker.start(
      'dependency',
      () => 1,
      () => {
        closed.push('dependency');
      },
    );
    await expect(
      tracker.start(
        'app',
        () =>
          cleanupFailedStartup(startup, () => {
            closed.push('app');
          }),
        () => undefined,
      ),
    ).rejects.toBe(startup);
    await expect(tracker.close(1000)).rejects.toThrow(
      'resource cleanup/start failed',
    );
    expect(closed).toEqual(['app', 'dependency']);
    expect(tracker.failures()).toEqual([startup]);
    await expect(tracker.drained()).resolves.toBeUndefined();
  });

  it('waits for a running fixture operation after the close deadline', async () => {
    const tracker = new ResourceTracker();
    const closed: string[] = [];

    await tracker.start(
      'dependency',
      () => 1,
      () => {
        closed.push('dependency');
      },
    );
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const running = tracker.operation('work', async () => {
      await gate;
    });

    await expect(tracker.close(20)).rejects.toThrow('work');
    expect(closed).toEqual([]);
    release();
    await running;
    await tracker.drained();
    expect(closed).toEqual(['dependency']);
  });

  it('closes resources that settled before teardown', async () => {
    const tracker = new ResourceTracker();
    const closed: string[] = [];

    await tracker.start(
      'ready',
      () => 'ready',
      (value) => {
        closed.push(value);
      },
    );
    await tracker.close(1000);
    expect(closed).toEqual(['ready']);
    expect(() =>
      tracker.start(
        'forbidden',
        () => 1,
        () => undefined,
      ),
    ).toThrow('closing');
  });

  it('captures a late start rejection without claiming cleanup success', async () => {
    const tracker = new ResourceTracker();
    let reject!: (error: Error) => void;
    const start = tracker.start(
      'failure',
      () =>
        new Promise<string>((_, r) => {
          reject = r;
        }),
      () => undefined,
    );
    const handled = start.catch(() => undefined);
    const startTime = Date.now();

    await expect(tracker.close(30)).rejects.toThrow('unconfirmed');
    expect(Date.now() - startTime).toBeGreaterThanOrEqual(20);
    reject(new Error('late rejection'));
    await handled;
    await tracker.drained();
    await expect(tracker.close(1000)).rejects.toThrow(
      'resource cleanup/start failed',
    );
  });

  it('reports an unresolved start and closes a late resource exactly once', async () => {
    const tracker = new ResourceTracker();
    let resolve!: (value: string) => void;
    const closed: string[] = [];
    const start = tracker.start(
      'late',
      () =>
        new Promise<string>((r) => {
          resolve = r;
        }),
      (v) => {
        closed.push(v);
      },
    );
    const outcome = start.catch(() => undefined);

    await expect(tracker.close(20)).rejects.toThrow('late');
    expect(closed).toEqual([]);
    resolve('resource');
    await outcome;
    await tracker.drained();
    expect(closed).toEqual(['resource']);
  });
});

describe('backup supervisor stdin', () => {
  it('captures EPIPE emitted before a write', async () => {
    const stream = new PassThrough();
    const input = supervisorInput(stream);
    const error = Object.assign(new Error('broken pipe'), { code: 'EPIPE' });

    stream.destroy(error);
    await new Promise((resolve) => setImmediate(resolve));
    await expect(input.write('stop\n', 1000)).rejects.toBe(error);
    expect(input.error()).toBe(error);
  });

  it('rejects a write that fails with EPIPE', async () => {
    const error = Object.assign(new Error('broken pipe'), { code: 'EPIPE' });
    const stream = new Writable({
      write(_chunk, _encoding, callback) {
        callback(error);
      },
    });
    const input = supervisorInput(stream);

    await expect(input.write('stop\n', 1000)).rejects.toBe(error);
    await new Promise((resolve) => setImmediate(resolve));
    expect(input.error()).toBe(error);
  });
});
