import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { createServer } from 'node:net';
import { scryptSync } from 'node:crypto';
import { Metadata, status } from '@grpc/grpc-js';
import { MongoClient } from 'mongodb';
import { GenericContainer, Wait } from 'testcontainers';
import { createMongoNativeIdentity } from '../../src/mongodb/mongodb-native-identity';

async function freePort(): Promise<number> {
  const server = createServer();

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as { port: number }).port;

  await new Promise<void>((resolve, reject) =>
    server.close((err) => (err ? reject(err) : resolve())),
  );

  return port;
}

void test(
  'authentication rejects a revoked user despite a proven stale secondary',
  { timeout: 180000 },
  async () => {
    const ports = await Promise.all([freePort(), freePort(), freePort()]);

    assert.equal(new Set(ports).size, 3);
    const addresses = ports.map((port) => `127.0.0.1:${port}`);
    const shell = ports
      .map(
        (port) =>
          `mkdir -p /tmp/db${port}; mongod --replSet authPrimary --bind_ip 127.0.0.1 --port ${port} --dbpath /tmp/db${port} --logpath /tmp/log${port} --setParameter enableTestCommands=1 --fork`,
      )
      .join(' && ');
    const container = await new GenericContainer(
      'mongo@sha256:8bb4442761a63a8dda452744082cdac9644b429807eb977b42324a63cef59ca4',
    )
      .withNetworkMode('host')
      .withCommand(['bash', '-c', `${shell} && echo READY && sleep infinity`])
      .withWaitStrategy(Wait.forLogMessage('READY'))
      .start();
    const clients: MongoClient[] = [];

    try {
      const direct = (port: number) => {
        const client = new MongoClient(
          `mongodb://127.0.0.1:${port}/?directConnection=true`,
          { serverSelectionTimeoutMS: 5000 },
        );

        clients.push(client);

        return client;
      };

      const nodes = ports.map(direct);

      await Promise.all(nodes.map((client) => client.connect()));
      await nodes[0].db('admin').command({
        replSetInitiate: {
          _id: 'authPrimary',
          members: addresses.map((host, _id) => ({
            _id,
            host,
            priority: _id === 0 ? 2 : 0,
            tags: { member: `node${_id}` },
          })),
        },
      });
      const deadline = Date.now() + 60000;

      while (true) {
        const states = await Promise.all(
          nodes.map((node) => node.db('admin').command({ hello: 1 })),
        );

        if (
          states[0].isWritablePrimary &&
          states.slice(1).every((state) => state.secondary)
        ) {
          break;
        }

        if (Date.now() > deadline) {
          throw new Error('replica set did not elect and replicate');
        }

        await new Promise((resolve) => setTimeout(resolve, 200));
      }

      const primary = nodes[0];
      const stale = nodes[1];
      const users = primary
        .db('primary_auth_test')
        .collection('adapter_auth_users');
      const salt = Buffer.alloc(16, 7);

      await users.insertOne(
        {
          _id: 'admin' as never,
          password_salt: salt,
          password_hash: scryptSync('secret', salt, 64),
          disabled: false,
          groups: ['$admins'],
        },
        { writeConcern: { w: 'majority' } },
      );

      // Wait until the specific secondary has the valid user before freezing it.
      while (
        !(await stale
          .db('primary_auth_test')
          .collection('adapter_auth_users')
          .findOne({ _id: 'admin' as never }, { readPreference: 'secondary' }))
      ) {
        if (Date.now() > deadline) {
          throw new Error('secondary did not replicate user');
        }

        await new Promise((resolve) => setTimeout(resolve, 200));
      }

      const client = new MongoClient(
        `mongodb://${addresses.join(',')}/?replicaSet=authPrimary`,
        {
          readPreference: 'secondary',
          readPreferenceTags: [{ member: 'node1' }],
          monitorCommands: true,
          serverSelectionTimeoutMS: 5000,
        },
      );

      clients.push(client);
      await client.connect();
      const commands: string[] = [];

      client.on('commandStarted', (event) => {
        if (
          event.commandName === 'find' &&
          event.command.find === 'adapter_auth_users'
        ) {
          commands.push(event.address);
        }
      });
      const metadata = new Metadata();

      metadata.set(
        'authorization',
        `Basic ${Buffer.from('admin:secret').toString('base64')}`,
      );
      const identity = createMongoNativeIdentity({
        client,
        database: 'primary_auth_test',
      });

      assert.equal(
        (await identity.principal.authenticate(metadata)).login,
        'admin',
      );
      assert.deepEqual(commands.splice(0), [addresses[0], addresses[0]]);
      await primary.db('admin').command({
        configureFailPoint: 'failCommand',
        mode: { times: 1 },
        data: { failCommands: ['find'], closeConnection: true },
      });
      assert.equal(
        (await identity.principal.authenticate(metadata)).login,
        'admin',
      );
      assert.deepEqual(commands.splice(0), [
        addresses[0],
        addresses[0],
        addresses[0],
      ]);
      const session = client.startSession();
      let attempts = 0;

      try {
        await primary.db('admin').command({
          configureFailPoint: 'failCommand',
          mode: { times: 1 },
          data: {
            failCommands: ['find'],
            errorCode: 112,
            errorLabels: ['TransientTransactionError'],
          },
        });
        await session.withTransaction(
          async () => {
            attempts++;
            assert.equal(
              (
                await identity.principal.authenticateWithSession(
                  metadata,
                  session,
                )
              ).login,
              'admin',
            );
          },
          { readPreference: 'primary', readConcern: { level: 'snapshot' } },
        );
        assert.equal(attempts, 2);
        assert.deepEqual(commands.splice(0), [
          addresses[0],
          addresses[0],
          addresses[0],
        ]);
      } finally {
        await session.endSession();
      }

      await stale
        .db('admin')
        .command({ configureFailPoint: 'stopReplProducer', mode: 'alwaysOn' });
      await users.updateOne(
        { _id: 'admin' as never },
        { $set: { disabled: true } },
        { writeConcern: { w: 'majority', wtimeoutMS: 10000 } },
      );
      assert.equal(
        (
          await stale
            .db('primary_auth_test')
            .collection('adapter_auth_users')
            .findOne({ _id: 'admin' as never }, { readPreference: 'secondary' })
        )?.disabled,
        false,
        'stale secondary must still show enabled',
      );
      assert.equal(
        (await users.findOne({ _id: 'admin' as never }))?.disabled,
        true,
      );
      await assert.rejects(
        identity.principal.authenticate(metadata),
        (error: { getError: () => { code: status } }) =>
          error.getError().code === status.UNAUTHENTICATED,
      );
      assert.deepEqual(commands.splice(0), [addresses[0]]);
      await primary.db('admin').command({ replSetStepDown: 60, force: true });
      await assert.rejects(
        identity.principal.authenticate(metadata),
        (error: { getError: () => { code: status } }) =>
          error.getError().code === status.UNAVAILABLE,
      );
      assert.ok(commands.every((address) => address === addresses[0]));
    } finally {
      await Promise.all(clients.map((client) => client.close()));
      await container.stop();
    }
  },
);
