import { MongoEventStoreService } from './mongodb-event-store.service';

test.each(['resolve', 'reject'] as const)(
  'startup times out without releasing hello ownership; late %s permits cleanup',
  async (settlement) => {
    jest.useFakeTimers();
    const exitCode = process.exitCode;
    const service = new MongoEventStoreService();
    let resolveHello!: (value: object) => void;
    let rejectHello!: (error: Error) => void;
    const hello = new Promise<object>((resolve, reject) => {
      resolveHello = resolve;
      rejectHello = reject;
    });
    const db = { command: jest.fn().mockReturnValue(hello), watch: jest.fn() };

    jest.spyOn(service['infrastructure'], 'connect').mockResolvedValue();
    jest
      .spyOn(service['infrastructure'], 'getSubscriptionDatabase')
      .mockReturnValue(db as never);
    const subscriptionClose = jest
      .spyOn(service['infrastructure'], 'closeSubscriptionClient')
      .mockResolvedValue();
    const close = jest
      .spyOn(service['infrastructure'], 'close')
      .mockResolvedValue();
    const diagnostic = jest.spyOn(console, 'error').mockImplementation();

    try {
      const startup = service.onModuleInit();
      const failure = startup.catch((error: unknown) => error);

      await jest.advanceTimersByTimeAsync(2100);
      const result = await Promise.race([failure, Promise.resolve('pending')]);

      expect(result).toBeInstanceOf(Error);
      expect((result as Error).message).toBe('MongoDB hello timed out');
      expect(close).not.toHaveBeenCalled();
      expect(subscriptionClose).not.toHaveBeenCalled();

      await service.onModuleDestroy();
      expect(close).not.toHaveBeenCalled();

      if (settlement === 'resolve') {
        resolveHello({});
      } else {
        rejectHello(new Error('late hello failure'));
      }

      await jest.advanceTimersByTimeAsync(0);
      expect(db.watch).not.toHaveBeenCalled();
      expect(subscriptionClose).toHaveBeenCalledTimes(1);
      expect(close).toHaveBeenCalledTimes(1);
      expect(process.exitCode).toBe(1);
    } finally {
      resolveHello({});
      process.exitCode = exitCode;
      diagnostic.mockRestore();
      jest.useRealTimers();
    }
  },
);

test('cleanup rejection preserves the original startup failure and keeps clients open', async () => {
  const originalExitCode = process.exitCode;
  const service = new MongoEventStoreService();
  const original = new Error('original startup failure');

  jest.spyOn(service['infrastructure'], 'connect').mockResolvedValue();
  jest
    .spyOn(service['infrastructure'], 'getSubscriptionDatabase')
    .mockReturnValue({} as never);
  jest
    .spyOn(service['subscriptionNotifier'], 'start')
    .mockRejectedValue(original);
  jest
    .spyOn(service['subscriptionNotifier'], 'close')
    .mockRejectedValue(new Error('cleanup failed'));
  const close = jest
    .spyOn(service['infrastructure'], 'close')
    .mockResolvedValue();
  const closeSubscription = jest
    .spyOn(service['infrastructure'], 'closeSubscriptionClient')
    .mockResolvedValue();
  const diagnostic = jest.spyOn(console, 'error').mockImplementation();

  try {
    await expect(service.onModuleInit()).rejects.toBe(original);
    expect(close).not.toHaveBeenCalled();
    expect(closeSubscription).not.toHaveBeenCalled();
    expect(process.exitCode).toBe(1);
    await expect(service.onModuleDestroy()).rejects.toThrow('cleanup failed');
  } finally {
    process.exitCode = originalExitCode;
    diagnostic.mockRestore();
  }
});

test('shutdown during a pending startup retains hello until it settles', async () => {
  jest.useFakeTimers();
  const originalExitCode = process.exitCode;
  const service = new MongoEventStoreService();
  let release!: (value: object) => void;
  const hello = new Promise<object>((resolve) => {
    release = resolve;
  });
  const command = jest.fn().mockReturnValue(hello);

  jest.spyOn(service['infrastructure'], 'connect').mockResolvedValue();
  jest
    .spyOn(service['infrastructure'], 'getSubscriptionDatabase')
    .mockReturnValue({ command } as never);
  const closeSubscription = jest
    .spyOn(service['infrastructure'], 'closeSubscriptionClient')
    .mockResolvedValue();
  const close = jest
    .spyOn(service['infrastructure'], 'close')
    .mockResolvedValue();
  const diagnostic = jest.spyOn(console, 'error').mockImplementation();

  try {
    const startup = service.onModuleInit().catch((error: unknown) => error);

    await jest.advanceTimersByTimeAsync(0);
    expect(command).toHaveBeenCalledTimes(1);
    const shutdown = service.onModuleDestroy();

    await jest.advanceTimersByTimeAsync(1100);
    await shutdown;
    expect(((await startup) as Error).message).toBe(
      'MongoDB subscription notifier is closed',
    );
    expect(closeSubscription).not.toHaveBeenCalled();
    expect(close).not.toHaveBeenCalled();
    release({});
    await jest.advanceTimersByTimeAsync(0);
    expect(closeSubscription).toHaveBeenCalledTimes(1);
    expect(close).toHaveBeenCalledTimes(1);
  } finally {
    release({});
    process.exitCode = originalExitCode;
    diagnostic.mockRestore();
    jest.useRealTimers();
  }
});
