import * as assert from 'node:assert/strict';
import { scryptSync } from 'node:crypto';
import * as grpc from '@grpc/grpc-js';
import { Collection, Document, MongoClient, MongoServerError } from 'mongodb';
import { asBuffer } from '../../src/mongodb/mongodb-principal.service';
import { UserMethod, UsersRpc } from './users-grpc-types';

export async function verifyCommitOutcomes(
  mongo: MongoClient,
  users: Collection<Document>,
  rpc: UsersRpc,
  actor: grpc.Metadata,
  call: (
    method: UserMethod,
    options: object,
    auth?: grpc.Metadata,
    peer?: UsersRpc,
  ) => Promise<number>,
): Promise<void> {
  // Real server failpoint: one unknown commit response, followed by the
  // driver's commit retry. This is not a primary election or lost reply.
  let failedCommits = 0;
  let commitAttempts = 0;
  let transactionInserts = 0;
  let observeCommitRetry = true;

  mongo.on('commandStarted', (event) => {
    if (!observeCommitRetry) {
      return;
    }

    if (event.commandName === 'commitTransaction') {
      commitAttempts++;
    }

    if (
      event.commandName === 'insert' &&
      event.command.insert === 'adapter_auth_users'
    ) {
      transactionInserts++;
    }
  });
  mongo.on('commandFailed', (event) => {
    if (
      event.commandName === 'commitTransaction' &&
      event.failure instanceof MongoServerError &&
      event.failure.hasErrorLabel('UnknownTransactionCommitResult')
    ) {
      failedCommits++;
    }
  });
  await mongo.db('admin').command({
    configureFailPoint: 'failCommand',
    mode: { times: 1 },
    data: {
      failCommands: ['commitTransaction'],
      errorCode: 2,
      errorLabels: ['UnknownTransactionCommitResult'],
    },
  });
  assert.equal(
    await call(
      'create',
      {
        loginName: 'commit-retry',
        fullName: 'Commit retry',
        password: 'retry-secret',
        groups: [],
      },
      actor,
    ),
    grpc.status.OK,
  );
  observeCommitRetry = false;
  assert.equal(failedCommits, 1);
  assert.equal(commitAttempts, 2);
  assert.equal(transactionInserts, 1, 'commit retry did not replay the insert');
  assert.equal(await users.countDocuments({ _id: 'commit-retry' as never }), 1);

  // Injection after the real withTransaction has committed, not a failover.
  // The resulting UNAVAILABLE is an unknown outcome, not evidence of rollback.
  const startSession = mongo.startSession.bind(
    mongo,
  ) as MongoClient['startSession'];
  let transactions = 0;

  mongo.startSession = (...args) => {
    const session = startSession(...args);
    const withTransaction = session.withTransaction.bind(
      session,
    ) as typeof session.withTransaction;

    session.withTransaction = async (...transactionArgs) => {
      transactions++;
      await withTransaction(...transactionArgs);
      const injected = new MongoServerError({
        message: 'injected unknown commit result',
      });

      injected.addErrorLabel('UnknownTransactionCommitResult');
      throw injected;
    };

    return session;
  };

  let unknownError: grpc.ServiceError | null = null;

  try {
    unknownError = await new Promise<grpc.ServiceError | null>((resolve) =>
      rpc.create(
        {
          options: {
            loginName: 'unknown-commit',
            fullName: 'Unknown',
            password: 'unknown-plaintext',
            groups: [],
          },
        },
        actor,
        (error) => resolve(error),
      ),
    );
  } finally {
    mongo.startSession = startSession;
  }

  assert.equal(unknownError?.code, grpc.status.UNAVAILABLE);
  assert.doesNotMatch(
    unknownError.message,
    /unknown-plaintext|injected unknown commit result/,
  );
  assert.equal(transactions, 1, 'no independent transaction replay');
  const committed = await users
    .find({ _id: 'unknown-commit' as never })
    .toArray();

  assert.equal(
    committed.length,
    1,
    'real commit persisted despite caller error',
  );
  assert.doesNotMatch(JSON.stringify(committed), /unknown-plaintext/);
  assert.deepEqual(
    asBuffer(committed[0].password_hash),
    scryptSync('unknown-plaintext', asBuffer(committed[0].password_salt)!, 64),
  );
}
