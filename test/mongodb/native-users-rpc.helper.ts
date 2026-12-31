import * as assert from 'node:assert/strict';
import * as grpc from '@grpc/grpc-js';
import { Collection, Document, MongoClient } from 'mongodb';
import { principalScryptPool } from '../../src/security/scrypt-pool';
import { UserMethod, UsersRpc } from './users-grpc-types';

export async function verifyUsersRpc(
  mongo: MongoClient,
  users: Collection<Document>,
  rpc: UsersRpc,
  metadata: grpc.Metadata,
  credentials: (login: string, password: string) => grpc.Metadata,
  call: (
    method: UserMethod,
    options: object,
    auth?: grpc.Metadata,
    peer?: UsersRpc,
  ) => Promise<number>,
  originalRun: typeof principalScryptPool.run,
): Promise<void> {
  assert.equal(
    await call('create', {
      loginName: 'new-user',
      fullName: 'New User',
      password: 'new-password',
      groups: [],
    }),
    grpc.status.OK,
  );
  const user = credentials('new-user', 'new-password');
  let derivations = 0;

  principalScryptPool.run = function <T>(
    work: () => Promise<T>,
    signal?: AbortSignal,
    allowQueue?: boolean,
  ): Promise<T> {
    derivations++;

    return originalRun(work, signal, allowQueue);
  };

  try {
    for (const [method, options] of [
      ['resetPassword', { loginName: 'new-user', newPassword: 'pass' }],
      [
        'create',
        {
          loginName: 'blocked',
          fullName: 'Blocked',
          password: 'pass',
          groups: [],
        },
      ],
    ] as Array<[UserMethod, object]>) {
      derivations = 0;
      assert.equal(
        await call(method, options, new grpc.Metadata()),
        grpc.status.UNAUTHENTICATED,
      );
      assert.equal(derivations, 0, `${method} anonymous target derivation`);
      derivations = 0;
      assert.equal(
        await call(method, options, user),
        grpc.status.PERMISSION_DENIED,
      );
      assert.equal(derivations, 1, `${method} non-admin only authenticates`);
    }
  } finally {
    principalScryptPool.run = originalRun;
  }

  const unchanged = await users.findOne({ _id: 'new-user' as never });
  const deniedCases: Array<[UserMethod, object]> = [
    [
      'create',
      {
        loginName: 'forbidden',
        fullName: 'Forbidden',
        password: 'pass',
        groups: [],
      },
    ],
    ['update', { loginName: 'new-user', fullName: 'Forbidden', groups: [] }],
    ['disable', { loginName: 'new-user' }],
    ['enable', { loginName: 'new-user' }],
    ['delete', { loginName: 'new-user' }],
    ['resetPassword', { loginName: 'new-user', newPassword: 'forbidden' }],
  ];

  for (const [method, options] of deniedCases) {
    assert.equal(
      await call(method, options, user),
      grpc.status.PERMISSION_DENIED,
      method,
    );
    assert.deepEqual(
      await users.findOne({ _id: 'new-user' as never }),
      unchanged,
    );
    assert.equal(await users.findOne({ _id: 'forbidden' as never }), null);
  }

  for (const method of [
    'create',
    'update',
    'disable',
    'enable',
    'delete',
    'resetPassword',
    'changePassword',
  ] as UserMethod[]) {
    assert.equal(await call(method, {}), grpc.status.INVALID_ARGUMENT, method);
    assert.deepEqual(
      await users.findOne({ _id: 'new-user' as never }),
      unchanged,
    );
  }

  assert.equal(
    await call(
      'update',
      { loginName: 'new-user', fullName: 'Forbidden', groups: [] },
      user,
    ),
    grpc.status.PERMISSION_DENIED,
  );
  assert.equal(
    await call(
      'update',
      { loginName: 'new-user', fullName: 'Forbidden', groups: [] },
      new grpc.Metadata(),
    ),
    grpc.status.UNAUTHENTICATED,
  );
  assert.equal(
    await call(
      'update',
      { loginName: 'new-user', fullName: 'Forbidden', groups: [] },
      credentials('admin', 'wrong'),
    ),
    grpc.status.UNAUTHENTICATED,
  );
  assert.equal(
    await call('update', {
      loginName: '',
      fullName: 'Forbidden',
      groups: [],
    }),
    grpc.status.INVALID_ARGUMENT,
  );
  assert.deepEqual(
    await users.findOne({ _id: 'new-user' as never }),
    unchanged,
  );
  assert.equal(
    await call('update', {
      loginName: 'new-user',
      fullName: 'Updated',
      groups: ['readers'],
    }),
    0,
  );
  const details = await new Promise<
    Array<{ userDetails: { fullName: string; groups: string[] } }>
  >((resolve, reject) => {
    const rows: Array<{
      userDetails: { fullName: string; groups: string[] };
    }> = [];
    const stream = rpc.details({ options: { loginName: 'new-user' } }, user);

    stream.on(
      'data',
      (row: { userDetails: { fullName: string; groups: string[] } }) =>
        rows.push(row),
    );
    stream.on('error', reject);
    stream.on('end', () => resolve(rows));
  });

  assert.equal(details[0].userDetails.fullName, 'Updated');
  assert.deepEqual(details[0].userDetails.groups, ['readers']);
  const deniedDetails = (auth: grpc.Metadata) =>
    new Promise<grpc.ServiceError>((resolve, reject) => {
      const stream = rpc.details({ options: { loginName: 'new-user' } }, auth);

      stream.on('data', () =>
        reject(new Error('Denied details disclosed a row')),
      );
      stream.on('error', resolve);
      stream.on('end', () => reject(new Error('Denied details succeeded')));
    });
  const anonymousDetails = await deniedDetails(new grpc.Metadata());

  assert.equal(anonymousDetails.code, grpc.status.PERMISSION_DENIED);
  assert.doesNotMatch(
    anonymousDetails.message,
    /new-user|New User|password_salt|password_hash/,
  );
  const badDetails = await deniedDetails(credentials('admin', 'wrong'));

  assert.equal(badDetails.code, grpc.status.UNAUTHENTICATED);
  assert.doesNotMatch(
    badDetails.message,
    /new-user|New User|password_salt|password_hash/,
  );
  await mongo.db('admin').command({
    configureFailPoint: 'failCommand',
    mode: { times: 1 },
    data: { failCommands: ['find'], errorCode: 13 },
  });
  const unavailableDetails = await deniedDetails(metadata);

  assert.equal(unavailableDetails.code, grpc.status.UNAVAILABLE);
  assert.doesNotMatch(
    unavailableDetails.message,
    /new-user|New User|password_salt|password_hash|not authorized/,
  );
  assert.equal(await call('disable', { loginName: 'new-user' }), 0);
  const disabled = await users.findOne({ _id: 'new-user' as never });

  assert.equal(disabled?.disabled, true);
  assert.equal(
    await call(
      'update',
      { loginName: 'new-user', fullName: 'Forbidden', groups: [] },
      user,
    ),
    grpc.status.PERMISSION_DENIED,
  );
  assert.deepEqual(await users.findOne({ _id: 'new-user' as never }), disabled);
  assert.equal(await call('enable', { loginName: 'new-user' }), 0);
  assert.equal(
    (await users.findOne({ _id: 'new-user' as never }))?.disabled,
    false,
  );
  assert.equal(
    await call('resetPassword', {
      loginName: 'new-user',
      newPassword: 'reset',
    }),
    0,
  );
  const afterReset = await users.findOne({ _id: 'new-user' as never });

  assert.equal(
    await call(
      'changePassword',
      {
        loginName: 'new-user',
        currentPassword: 'wrong',
        newPassword: 'changed',
      },
      credentials('new-user', 'reset'),
    ),
    grpc.status.PERMISSION_DENIED,
  );
  assert.deepEqual(
    await users.findOne({ _id: 'new-user' as never }),
    afterReset,
  );
  assert.equal(
    await call(
      'changePassword',
      {
        loginName: 'new-user',
        currentPassword: 'reset',
        newPassword: 'changed',
      },
      credentials('new-user', 'reset'),
    ),
    0,
  );
  assert.equal(
    await call(
      'changePassword',
      {
        loginName: 'new-user',
        currentPassword: 'changed',
        newPassword: 'final',
      },
      metadata,
    ),
    0,
  );
  assert.equal(await call('delete', { loginName: 'new-user' }), 0);
  assert.equal(await users.findOne({ _id: 'new-user' as never }), null);
}
