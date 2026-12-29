import { randomBytes, scryptSync } from 'node:crypto';
import { MongoClient } from 'mongodb';

type Credential = { username: string; password: string };

export async function seedMongo(admin: Credential, password: string) {
  const client = new MongoClient(process.env.MONGODB_URI ?? '');

  try {
    await client.connect();
    const db = client.db(process.env.MONGODB_DATABASE);

    for (const [user, groups] of [
      [admin, ['$admins']],
      [{ username: 'write-alice', password }, ['writers']],
      [{ username: 'write-bob', password }, []],
    ] as [Credential, string[]][]) {
      const salt = randomBytes(16);

      await db
        .collection<{
          _id: string;
          password_salt: Buffer;
          password_hash: Buffer;
          disabled: boolean;
          groups: string[];
        }>('adapter_auth_users')
        .insertOne({
          _id: user.username,
          password_salt: salt,
          password_hash: scryptSync(password, salt, 64),
          disabled: false,
          groups,
        });
    }
  } finally {
    await client.close();
  }
}
