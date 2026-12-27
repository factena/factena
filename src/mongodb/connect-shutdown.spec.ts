import { MongoEventStoreService } from './mongodb-event-store.service';
import { Timestamp } from 'mongodb';

test('idle notifier poll drains within the lifecycle shutdown deadline', async () => {
  jest.useFakeTimers();
  const exitCode = process.exitCode;
  const service = new MongoEventStoreService();
  const stream = {
    tryNext: jest.fn(),
    close: jest
      .fn()
      .mockImplementation(
        () => new Promise<void>((resolve) => setTimeout(resolve, 20)),
      ),
    closed: false,
  };
  const watch = jest.fn((_pipeline, options: { maxAwaitTimeMS: number }) => {
    stream.tryNext.mockImplementation(
      () =>
        new Promise((resolve) => {
          setTimeout(() => resolve(null), options.maxAwaitTimeMS);
        }),
    );

    return stream;
  });

  jest.spyOn(service['infrastructure'], 'connect').mockResolvedValue();
  jest
    .spyOn(service['infrastructure'], 'getSubscriptionDatabase')
    .mockReturnValue({
      command: () =>
        Promise.resolve({ operationTime: new Timestamp({ t: 1, i: 1 }) }),
      watch,
    } as never);
  const closeSubscription = jest
    .spyOn(service['infrastructure'], 'closeSubscriptionClient')
    .mockResolvedValue();
  const close = jest
    .spyOn(service['infrastructure'], 'close')
    .mockResolvedValue();
  const diagnostic = jest.spyOn(console, 'error').mockImplementation();

  try {
    await service.onModuleInit();
    await jest.advanceTimersByTimeAsync(0);
    expect(stream.tryNext).toHaveBeenCalledTimes(1);
    const shutdown = service.onModuleDestroy();

    await jest.advanceTimersByTimeAsync(1000);
    await shutdown;
    expect(closeSubscription).toHaveBeenCalledTimes(1);
    expect(close).toHaveBeenCalledTimes(1);
    expect(process.exitCode).toBe(exitCode);
  } finally {
    process.exitCode = exitCode;
    diagnostic.mockRestore();
    jest.useRealTimers();
  }
});

test.each(['resolve', 'reject'] as const)(
  'shutdown owns pending connect through late %s without starting a subscription',
  async (settlement) => {
    jest.useFakeTimers();
    const exitCode = process.exitCode;
    const service = new MongoEventStoreService();
    let resolve!: () => void;
    let reject!: (error: Error) => void;
    const connect = new Promise<void>((ok, fail) => {
      resolve = ok;
      reject = fail;
    });
    const failure = new Error('connect failed');

    jest.spyOn(service['infrastructure'], 'connect').mockReturnValue(connect);
    const db = jest.spyOn(service['infrastructure'], 'getSubscriptionDatabase');
    const subClose = jest
      .spyOn(service['infrastructure'], 'closeSubscriptionClient')
      .mockResolvedValue();
    const close = jest
      .spyOn(service['infrastructure'], 'close')
      .mockResolvedValue();
    const diagnostic = jest.spyOn(console, 'error').mockImplementation();

    try {
      const startup = service.onModuleInit().catch((error: unknown) => error);
      const shutdown = service.onModuleDestroy();

      await jest.advanceTimersByTimeAsync(1100);
      await shutdown;
      expect(subClose).not.toHaveBeenCalled();
      expect(close).not.toHaveBeenCalled();
      expect(process.exitCode).toBe(1);

      if (settlement === 'resolve') {
        resolve();
      } else {
        reject(failure);
      }

      await jest.advanceTimersByTimeAsync(0);
      const result = await startup;

      if (settlement === 'reject') {
        expect(result).toBe(failure);
      } else {
        expect(result).toBeInstanceOf(Error);
      }

      expect(db).not.toHaveBeenCalled();
      expect(subClose).toHaveBeenCalledTimes(1);
      expect(close).toHaveBeenCalledTimes(1);
    } finally {
      resolve();
      process.exitCode = exitCode;
      diagnostic.mockRestore();
      jest.useRealTimers();
    }
  },
);
