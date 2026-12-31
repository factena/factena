import * as assert from 'node:assert/strict';
import { test } from 'node:test';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoClient } from 'mongodb';
import { MongoEventStoreLifecycle } from '../../src/mongodb/mongodb-event-store-lifecycle';
import { MongoInfrastructureService } from '../../src/mongodb/mongodb-infrastructure.service';

class Lifecycle extends MongoEventStoreLifecycle {
  constructor(infrastructure?: MongoInfrastructureService) {
    super(infrastructure);
  }

  getInfrastructure() {
    return this.infrastructure;
  }

  async work(gate: Promise<void>) {
    return this.trackRead(async () => {
      await gate;
    });
  }

  failNotifierClose(error: Error) {
    const close = this.subscriptionNotifier.close.bind(
      this.subscriptionNotifier,
    ) as () => Promise<void>;

    this.subscriptionNotifier.close = async () => {
      await close();
      throw error;
    };
  }

  protected appendGroupMember(): Promise<never> {
    throw new Error('unused');
  }
}

void test('concurrent startup is owned until connect cleanup settles', async () => {
  const infra = new MongoInfrastructureService(
    'mongodb://127.0.0.1:1',
    'fixture',
  );
  const lifecycle = new Lifecycle(infra);
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let calls = 0;

  infra.connect = async () => {
    calls += 1;
    await gate;
  };

  const first = lifecycle.onModuleInit();
  const second = lifecycle.onModuleInit();
  const firstResult = first.catch((error: unknown) => error);
  const secondResult = second.catch((error: unknown) => error);

  await Promise.resolve();
  const shutdown = lifecycle.onModuleDestroy();
  let drained = false;
  const drain = lifecycle.whenDrainConfirmed().then(() => {
    drained = true;
  });

  try {
    assert.equal(first, second);
    assert.equal(calls, 1);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(drained, false);
  } finally {
    release();
    await Promise.all([firstResult, secondResult, shutdown, drain]);
    await infra.close();
  }

  await assert.rejects(lifecycle.onModuleInit(), /closed/i);
});

void test('failed startup is sticky while shutdown waits for other work', async () => {
  const infra = new MongoInfrastructureService(
    'mongodb://127.0.0.1:1',
    'fixture',
  );
  const lifecycle = new Lifecycle(infra);
  const error = new Error('connect failed');
  let calls = 0;

  infra.connect = () => {
    calls += 1;

    return Promise.reject(error);
  };

  const first = lifecycle.onModuleInit();

  assert.equal(first, lifecycle.onModuleInit());
  await assert.rejects(first, (caught: unknown) => caught === error);
  assert.equal(first, lifecycle.onModuleInit());
  assert.equal(calls, 1);
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const work = lifecycle.work(gate);
  const shutdown = lifecycle.onModuleDestroy();
  let done = false;
  const drain = lifecycle.whenDrainConfirmed().then(() => {
    done = true;
  });

  try {
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(done, false);
    await assert.rejects(lifecycle.onModuleInit(), /closed/i);
  } finally {
    release();
    await Promise.all([work, shutdown, drain]);
    await infra.close();
  }
});

void test('reentrant shutdown during connect retains startup work', async () => {
  const infra = new MongoInfrastructureService(
    'mongodb://127.0.0.1:1',
    'fixture',
  );
  const lifecycle = new Lifecycle(infra);
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let shutdown!: Promise<void>;

  infra.connect = () => {
    shutdown = lifecycle.onModuleDestroy();

    return gate;
  };

  const startup = lifecycle.onModuleInit();
  const outcome = startup.catch((error: unknown) => error);
  let drained = false;
  const drain = lifecycle.whenDrainConfirmed().then(() => {
    drained = true;
  });

  try {
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(drained, false);
  } finally {
    release();
    await Promise.all([shutdown, drain, outcome]);
    await infra.close();
  }

  assert.match(String(await outcome), /closed/i);
});

void test(
  'borrowed infrastructure survives index failure and graceful shutdown',
  { timeout: 120000 },
  async () => {
    const container = await new GenericContainer(
      'mongo@sha256:8bb4442761a63a8dda452744082cdac9644b429807eb977b42324a63cef59ca4',
    )
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withStartupTimeout(60000)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    let infra: MongoInfrastructureService | undefined;

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0);
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true&serverSelectionTimeoutMS=5000`;

      infra = new MongoInfrastructureService(uri, 'borrow_test');
      const client = infra.getClient();
      const invalid = new MongoClient(uri);

      try {
        assert.throws(
          () => new Lifecycle(invalid as unknown as MongoInfrastructureService),
          /concrete MongoInfrastructureService/,
        );
      } finally {
        await invalid.close();
      }

      await client.connect();
      const concurrent = new Lifecycle(infra);
      const realConnect = infra.connect.bind(infra) as typeof infra.connect;
      let releaseConnect!: () => void;
      let connectReady!: () => void;
      const connectGate = new Promise<void>((resolve) => {
        releaseConnect = resolve;
      });
      const connectSeen = new Promise<void>((resolve) => {
        connectReady = resolve;
      });
      let connectCalls = 0;

      infra.connect = async (options) => {
        connectCalls += 1;
        await realConnect(options);
        const session = client.startSession();

        try {
          await client.db('admin').command({ ping: 1 }, { session });
          connectReady();
          await connectGate;
        } finally {
          await session.endSession();
        }
      };

      const firstInit = concurrent.onModuleInit();
      const secondInit = concurrent.onModuleInit();
      const initOutcome = firstInit.catch((error: unknown) => error);

      try {
        assert.equal(firstInit, secondInit);
        await connectSeen;
        assert.equal(connectCalls, 1);
        const shutdown = concurrent.onModuleDestroy();
        const drain = concurrent.whenDrainConfirmed();
        let drained = false;

        void drain.then(() => {
          drained = true;
        });
        await new Promise((resolve) => setTimeout(resolve, 30));
        assert.equal(drained, false);
        assert.equal((await client.db('admin').command({ ping: 1 })).ok, 1);
        releaseConnect();
        await Promise.all([shutdown, drain, initOutcome]);
        assert.match(String(await initOutcome), /closed/i);
        assert.equal((await client.db('admin').command({ ping: 1 })).ok, 1);
      } finally {
        releaseConnect();
        await initOutcome;
        infra.connect = realConnect;
      }

      const events = client.db('borrow_test').collection('stream_events');

      await events.drop();
      await events.insertMany([
        { position: 1, streamName: 'a', generation: 1, revision: 1 },
        { position: 2, streamName: 'a', generation: 1, revision: 1 },
      ]);
      const failing = new Lifecycle(infra);

      assert.equal(failing.getInfrastructure(), infra);
      await assert.rejects(failing.onModuleInit());
      assert.equal((await client.db('admin').command({ ping: 1 })).ok, 1);
      await events.deleteMany({});
      const lifecycle = new Lifecycle(infra);

      await lifecycle.onModuleInit();
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const work = lifecycle.work(gate);
      let settled = false;
      const shutdown = lifecycle.onModuleDestroy().then(() => {
        settled = true;
      });

      await new Promise((resolve) => setTimeout(resolve, 50));
      assert.equal(settled, false);
      release();
      await work;
      await shutdown;
      assert.equal((await client.db('admin').command({ ping: 1 })).ok, 1);
      assert.equal(
        (await infra.getSubscriptionDatabase().command({ ping: 1 })).ok,
        1,
      );
      const timed = new Lifecycle(infra);

      await timed.onModuleInit();
      let releaseTimed!: () => void;
      const timedGate = new Promise<void>((resolve) => {
        releaseTimed = resolve;
      });
      let workSettled = false;
      const timedWork = timed.work(timedGate).then(() => {
        workSettled = true;
      });
      let drain: Promise<void> | undefined;
      const oldExit = process.exitCode;

      try {
        const shutdownTimed = timed.onModuleDestroy();

        drain = timed.whenDrainConfirmed();
        assert.equal(timed.onModuleDestroy(), shutdownTimed);
        assert.equal(timed.whenDrainConfirmed(), drain);
        let drained = false;

        void drain.then(() => {
          drained = true;
        });
        await assert.rejects(shutdownTimed, /unconfirmed/i);
        assert.equal(drained, false);
        assert.equal(process.exitCode, 1);
        assert.equal(workSettled, false);
        await assert.rejects(timed.work(Promise.resolve()), /closed/i);
        assert.equal((await client.db('admin').command({ ping: 1 })).ok, 1);
        assert.equal(
          (await infra.getSubscriptionDatabase().command({ ping: 1 })).ok,
          1,
        );
      } finally {
        releaseTimed();
        await timedWork;
        await drain;
        process.exitCode = oldExit;
      }

      const failingDrain = new Lifecycle(infra);

      await failingDrain.onModuleInit();
      const cleanupError = new Error('injected notifier cleanup failure');

      failingDrain.failNotifierClose(cleanupError);
      let releaseFailure!: () => void;
      const failureGate = new Promise<void>((resolve) => {
        releaseFailure = resolve;
      });
      const held = failingDrain.work(failureGate);
      const response = failingDrain.onModuleDestroy();
      const completion = failingDrain.whenDrainConfirmed();
      let completed = false;

      void completion.then(
        () => {
          completed = true;
        },
        () => {
          completed = true;
        },
      );

      try {
        await assert.rejects(response, /unconfirmed/i);
        assert.equal(completed, false);
      } finally {
        releaseFailure();
        await held;
      }

      await assert.rejects(completion, (error: Error) => {
        assert.equal(error, cleanupError);

        return true;
      });
      process.exitCode = oldExit;

      const startup = new Lifecycle(infra);
      const originalDatabase = infra.getSubscriptionDatabase.bind(
        infra,
      ) as typeof infra.getSubscriptionDatabase;
      const subscriptionDb = originalDatabase();
      const originalCommand = subscriptionDb.command.bind(
        subscriptionDb,
      ) as typeof subscriptionDb.command;
      let releaseHello!: () => void;
      let helloStarted!: () => void;
      const helloGate = new Promise<void>((resolve) => {
        releaseHello = resolve;
      });
      const helloSeen = new Promise<void>((resolve) => {
        helloStarted = resolve;
      });

      subscriptionDb.command = async (
        ...args: Parameters<typeof subscriptionDb.command>
      ) => {
        const result = await originalCommand(...args);

        if ((args[0] as { hello?: number }).hello === 1) {
          helloStarted();
          await helloGate;
        }

        return result;
      };

      infra.getSubscriptionDatabase = () => subscriptionDb;

      try {
        const init = startup.onModuleInit();

        await helloSeen;
        await assert.rejects(init, /hello timed out/i);
        const startupDrain = startup.whenDrainConfirmed();
        let done = false;

        void startupDrain.then(() => {
          done = true;
        });
        await Promise.resolve();
        assert.equal(done, false);
        assert.equal((await client.db('admin').command({ ping: 1 })).ok, 1);
        releaseHello();
        await startupDrain;
      } finally {
        releaseHello();
        infra.getSubscriptionDatabase = originalDatabase;
        process.exitCode = oldExit;
      }

      const racing = new Lifecycle(infra);
      let releaseRace!: () => void;
      let raceStarted!: () => void;
      const raceGate = new Promise<void>((resolve) => {
        releaseRace = resolve;
      });
      const raceSeen = new Promise<void>((resolve) => {
        raceStarted = resolve;
      });

      subscriptionDb.command = async (
        ...args: Parameters<typeof subscriptionDb.command>
      ) => {
        const result = await originalCommand(...args);

        if ((args[0] as { hello?: number }).hello === 1) {
          raceStarted();
          await raceGate;
        }

        return result;
      };

      infra.getSubscriptionDatabase = () => subscriptionDb;
      const raceInit = racing.onModuleInit();
      const raceOutcome = raceInit.catch((error: unknown) => error);

      try {
        assert.equal(raceInit, racing.onModuleInit());
        await raceSeen;
        const raceShutdown = racing.onModuleDestroy();
        const raceDrain = racing.whenDrainConfirmed();
        let raceDrained = false;

        void raceDrain.then(() => {
          raceDrained = true;
        });
        await new Promise((resolve) => setTimeout(resolve, 30));
        assert.equal(raceDrained, false);
        releaseRace();
        await Promise.all([raceShutdown, raceDrain, raceOutcome]);
        assert.match(String(await raceOutcome), /closed/i);
      } finally {
        releaseRace();
        await raceOutcome;
        subscriptionDb.command = originalCommand;
        infra.getSubscriptionDatabase = originalDatabase;
        process.exitCode = oldExit;
      }

      const ownerInfra = new MongoInfrastructureService(
        uri,
        'owner_close_test',
      );
      const borrower = new Lifecycle(ownerInfra);

      assert.throws(() => borrower.whenDrainConfirmed(), /not started/);
      await borrower.onModuleInit();
      const ownerClient = ownerInfra.getClient();
      const ownerSubscriptionDb = ownerInfra.getSubscriptionDatabase();

      await borrower.onModuleDestroy();
      await assert.rejects(borrower.onModuleInit(), /closed/i);
      await Promise.all([borrower.whenDrainConfirmed()]);
      await ownerInfra.close();
      await assert.rejects(
        ownerClient.db('admin').command({ ping: 1 }),
        /must be connected/i,
      );
      await assert.rejects(
        ownerSubscriptionDb.command({ ping: 1 }),
        /must be connected/i,
      );

      const previousUri = process.env.MONGODB_URI;
      const previousDb = process.env.MONGODB_DATABASE;

      process.env.MONGODB_URI = uri;
      process.env.MONGODB_DATABASE = 'owned_test';

      try {
        const owned = new Lifecycle();
        const ownedClient = owned.getInfrastructure().getClient();

        await owned.onModuleInit();
        await owned.onModuleDestroy();
        await assert.rejects(
          ownedClient.db('admin').command({ ping: 1 }),
          /must be connected/i,
        );
      } finally {
        if (previousUri === undefined) {
          delete process.env.MONGODB_URI;
        } else {
          process.env.MONGODB_URI = previousUri;
        }

        if (previousDb === undefined) {
          delete process.env.MONGODB_DATABASE;
        } else {
          process.env.MONGODB_DATABASE = previousDb;
        }
      }
    } finally {
      await infra?.close();
      await container.stop();
    }
  },
);
