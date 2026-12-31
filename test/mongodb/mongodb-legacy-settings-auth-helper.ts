import { Metadata } from '@grpc/grpc-js';
import { Db, MongoClient } from 'mongodb';
import { authorizeDeleteInTransaction } from '../../src/mongodb/mongodb-delete-authorization';

export async function assertLegacySettingsAuthorized(
  mongo: MongoClient,
  db: Db,
): Promise<void> {
  const metadata = new Metadata();

  metadata.set(
    'authorization',
    `Basic ${Buffer.from('admin:secret').toString('base64')}`,
  );
  process.env.MONGODB_TEST_WRITE_AUTH = 'true';
  process.env.MONGODB_TEST_WRITE_FENCE = 'true';
  process.env.EXPERIMENTAL_WRITE_AUTH = 'true';
  const session = mongo.startSession();

  try {
    await session.withTransaction(() =>
      authorizeDeleteInTransaction(mongo, db, session, '$settings', true, {
        authorizationMetadata: metadata,
        signal: new AbortController().signal,
      }),
    );
  } finally {
    await session.endSession();
    process.env.MONGODB_TEST_WRITE_AUTH = 'false';
    process.env.MONGODB_TEST_WRITE_FENCE = 'false';
    process.env.EXPERIMENTAL_WRITE_AUTH = 'false';
  }
}
