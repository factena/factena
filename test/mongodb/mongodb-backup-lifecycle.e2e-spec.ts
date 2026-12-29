import { PassThrough, Writable } from 'node:stream';
import { ResourceTracker, supervisorInput } from './mongodb-backup-lifecycle';

describe('resource ownership', () => {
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
