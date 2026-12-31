import * as assert from 'node:assert/strict';
import { scryptSync } from 'node:crypto';
import * as grpc from '@grpc/grpc-js';
import { Binary, Collection, Document, MongoClient } from 'mongodb';
import { RpcException } from '@nestjs/microservices';
import { MongoUsersCore } from '../../src/mongodb/mongodb-users.service';
import {
  asBuffer,
  MongoPrincipalService,
} from '../../src/mongodb/mongodb-principal.service';
import { UserMethod, UsersRpc } from './users-grpc-types';

export async function verifyCredentialSubtypes(
  mongo: MongoClient,
  mongoUri: string,
  users: Collection<Document>,
  metadata: grpc.Metadata,
  credentials: (login: string, password: string) => grpc.Metadata,
  call: (
    method: UserMethod,
    options: object,
    auth?: grpc.Metadata,
    peer?: UsersRpc,
  ) => Promise<number>,
): Promise<void> {
  // Verify the BSON subtype survives every credential read, including
  // transaction reads on independently configured Mongo clients.
  const promoted = new MongoClient(mongoUri, { promoteBuffers: true });

  await promoted.connect();

  try {
    for (const candidateClient of [promoted, mongo]) {
      const principal = new MongoPrincipalService(
        candidateClient,
        'native_identity',
      );
      const core = new MongoUsersCore(candidateClient, 'native_identity');

      assert.equal(asBuffer(Buffer.alloc(16)), undefined);
      const validSalt = Buffer.alloc(16, 43);

      await users.replaceOne(
        { _id: 'subtype-valid' as never },
        {
          _id: 'subtype-valid' as never,
          full_name: 'Valid',
          groups: [],
          disabled: false,
          updated_at: new Date(),
          password_salt: validSalt,
          password_hash: scryptSync('valid-secret', validSalt, 64),
        },
        { upsert: true },
      );
      assert.equal(
        (
          await principal.authenticate(
            credentials('subtype-valid', 'valid-secret'),
          )
        ).login,
        'subtype-valid',
      );
      await core.create(metadata, {
        loginName: 'subtype-valid',
        fullName: 'Valid',
        password: 'valid-secret',
        groups: [],
      });
      await core.changePassword(
        metadata,
        'subtype-valid',
        'valid-secret',
        'new-valid-secret',
      );
      assert.equal(
        (
          await principal.authenticate(
            credentials('subtype-valid', 'new-valid-secret'),
          )
        ).login,
        'subtype-valid',
      );

      for (const field of ['password_salt', 'password_hash'] as const) {
        const malformedSalt = Buffer.alloc(16, 42);
        const malformedHash = scryptSync('target-secret', malformedSalt, 64);
        const record = {
          _id: 'subtype-target' as never,
          full_name: 'Subtype Target',
          groups: [],
          disabled: false,
          updated_at: new Date(),
          password_salt:
            field === 'password_salt'
              ? new Binary(malformedSalt, 128)
              : new Binary(malformedSalt),
          password_hash:
            field === 'password_hash'
              ? new Binary(malformedHash, 128)
              : new Binary(malformedHash),
        };

        await users.replaceOne({ _id: record._id }, record, {
          upsert: true,
        });
        const rejectCode = (expected: number) => (error: unknown) =>
          error instanceof RpcException &&
          (error.getError() as { code: number }).code === expected;
        const wire = await candidateClient
          .db('native_identity')
          .collection('adapter_auth_users')
          .findOne({ _id: record._id }, { promoteBuffers: false });

        assert.ok(wire?.[field] instanceof Binary);
        assert.equal(wire[field].sub_type, 128);
        await assert.rejects(
          principal.authenticate(
            credentials('subtype-target', 'target-secret'),
          ),
          rejectCode(grpc.status.UNAUTHENTICATED),
        );
        const session = candidateClient.startSession();

        try {
          await assert.rejects(
            session.withTransaction(
              () =>
                principal.authenticateWithSession(
                  credentials('subtype-target', 'target-secret'),
                  session,
                ),
              { readConcern: { level: 'snapshot' } },
            ),
            rejectCode(grpc.status.UNAUTHENTICATED),
          );
        } finally {
          await session.endSession();
        }

        assert.equal(
          await call(
            'changePassword',
            {
              loginName: 'subtype-target',
              currentPassword: 'target-secret',
              newPassword: 'changed',
            },
            credentials('subtype-target', 'target-secret'),
          ),
          grpc.status.UNAUTHENTICATED,
        );
        await assert.rejects(
          core.create(metadata, {
            loginName: 'subtype-target',
            fullName: 'Subtype Target',
            password: 'target-secret',
            groups: [],
          }),
          rejectCode(grpc.status.FAILED_PRECONDITION),
        );
        await assert.rejects(
          core.changePassword(
            metadata,
            'subtype-target',
            'target-secret',
            'changed',
          ),
          rejectCode(grpc.status.PERMISSION_DENIED),
        );
        const after = await users.findOne(
          { _id: record._id },
          { promoteBuffers: false },
        );

        assert.deepEqual(after, record);
      }
    }
  } finally {
    await promoted.close();
    await users.deleteOne({ _id: 'subtype-target' as never });
    await users.deleteOne({ _id: 'subtype-valid' as never });
  }
}
