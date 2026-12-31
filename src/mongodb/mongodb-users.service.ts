import { Metadata, status } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';
import { randomBytes, timingSafeEqual } from 'node:crypto';
import { deriveUserHash } from '../security/user-password';
import { MongoClient, MongoServerError } from 'mongodb';
import {
  asBuffer,
  DisabledMongoPrincipalError,
  MongoPrincipalService,
} from './mongodb-principal.service';
import { touchMongoAuthorizationFence } from './mongodb-security-state';
import { DetailsResp } from '../interfaces/users';
import { assertUsableCredential } from './mongodb-user-credential-bounds';

/** Internal transactional lifecycle; the caller owns the Mongo client. */
export class MongoUsersCore {
  private readonly principal: MongoPrincipalService;

  constructor(
    private readonly client: MongoClient,
    private readonly database: string,
  ) {
    this.principal = new MongoPrincipalService(client, database);
  }

  private async authorizeAdmin(metadata: Metadata | undefined): Promise<void> {
    try {
      const actor = await this.principal.authenticate(metadata);

      if (!actor.groups.includes('$admins')) {
        throw new RpcException({
          code: status.PERMISSION_DENIED,
          message: 'Administrator required',
        });
      }
    } catch (error) {
      if (error instanceof DisabledMongoPrincipalError) {
        throw new RpcException({
          code: status.PERMISSION_DENIED,
          message: 'Administrator required',
        });
      }

      throw error;
    }
  }

  private async mutate(
    metadata: Metadata | undefined,
    operation: (session: import('mongodb').ClientSession) => Promise<void>,
    requireAdmin = true,
  ): Promise<void> {
    const session = this.client.startSession();

    try {
      await session.withTransaction(
        async () => {
          const actor = await this.principal.authenticateWithSession(
            metadata,
            session,
          );

          if (requireAdmin && !actor.groups.includes('$admins')) {
            throw new RpcException({
              code: status.PERMISSION_DENIED,
              message: 'Administrator required',
            });
          }

          await touchMongoAuthorizationFence(
            this.client,
            this.database,
            session,
          );
          await operation(session);
        },
        {
          readPreference: 'primary',
          readConcern: { level: 'snapshot' },
          writeConcern: { w: 'majority' },
        },
      );
    } catch (error) {
      if (error instanceof DisabledMongoPrincipalError) {
        throw new RpcException({
          code: status.PERMISSION_DENIED,
          message: 'Administrator required',
        });
      }

      if (error instanceof RpcException) {
        throw error;
      }

      if (error instanceof MongoServerError && error.code === 11000) {
        throw new RpcException({
          code: status.ALREADY_EXISTS,
          message: 'User already exists',
        });
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    } finally {
      await session.endSession();
    }
  }

  async create(
    metadata: Metadata | undefined,
    options: {
      loginName: string;
      fullName: string;
      password: string;
      groups: string[];
    },
  ): Promise<void> {
    assertUsableCredential(options.loginName, options.password);
    await this.authorizeAdmin(metadata);
    const salt = randomBytes(16);
    const hash = await deriveUserHash(options.password, salt);

    await this.mutate(metadata, async (session) => {
      const users = this.client.db(this.database).collection<{
        _id: string;
        full_name: string;
        password_salt: Buffer;
        password_hash: Buffer;
        groups: string[];
        disabled: boolean;
      }>('adapter_auth_users');
      const existing = await users.findOne(
        { _id: options.loginName },
        { session, promoteBuffers: false },
      );

      if (existing) {
        const existingSalt = asBuffer(existing.password_salt);
        const existingHash = asBuffer(existing.password_hash);
        const valid =
          existingSalt?.length === 16 && existingHash?.length === 64;
        const candidate = valid
          ? await deriveUserHash(options.password, existingSalt)
          : undefined;

        if (
          existing.disabled === false &&
          existing.full_name === options.fullName &&
          Array.isArray(existing.groups) &&
          existing.groups.length === options.groups.length &&
          existing.groups.every((group, i) => group === options.groups[i]) &&
          candidate &&
          existingHash &&
          timingSafeEqual(candidate, existingHash)
        ) {
          return;
        }

        throw new RpcException({
          code: status.FAILED_PRECONDITION,
          message: 'User already exists',
        });
      }

      await users.insertOne(
        {
          _id: options.loginName,
          full_name: options.fullName,
          password_salt: salt,
          password_hash: hash,
          groups: [...options.groups],
          disabled: false,
          updated_at: new Date(),
        } as never,
        { session },
      );
    });
  }

  async disable(metadata: Metadata | undefined, login: string): Promise<void> {
    return this.setDisabled(metadata, login, true);
  }

  async update(
    metadata: Metadata | undefined,
    options: { loginName: string; fullName: string; groups: string[] },
  ): Promise<void> {
    await this.mutate(metadata, async (session) => {
      const result = await this.client
        .db(this.database)
        .collection<{ _id: string }>('adapter_auth_users')
        .updateOne(
          { _id: options.loginName },
          {
            $set: {
              full_name: options.fullName,
              groups: [...options.groups],
              updated_at: new Date(),
            },
          },
          { session },
        );

      if (result.matchedCount !== 1) {
        throw new RpcException({
          code: status.NOT_FOUND,
          message: 'User not found',
        });
      }
    });
  }

  async details(
    metadata: Metadata | undefined,
    login: string,
  ): Promise<DetailsResp[]> {
    if ((metadata?.get('authorization') ?? []).length === 0) {
      throw new RpcException({
        code: status.PERMISSION_DENIED,
        message: 'Authentication required',
      });
    }

    const session = this.client.startSession();

    try {
      let output: DetailsResp[] = [];

      await session.withTransaction(
        async () => {
          await this.principal.authenticateWithSession(metadata, session);
          const configured = process.env.MONGODB_NATIVE_USERS_DETAILS_LIMIT;
          const limit = configured === undefined ? 1000 : Number(configured);

          if (!Number.isSafeInteger(limit) || limit < 1 || limit > 10000) {
            throw new RpcException({
              code: status.UNAVAILABLE,
              message: 'User details configuration unavailable',
            });
          }

          const users = this.client
            .db(this.database)
            .collection<{
              _id: string;
              full_name: string;
              groups: string[];
              disabled: boolean;
              updated_at: Date;
            }>('adapter_auth_users')
            .find(login ? { _id: login } : {}, {
              session,
              projection: {
                _id: 1,
                full_name: 1,
                groups: 1,
                disabled: 1,
                updated_at: 1,
              },
            })
            .sort({ _id: 1 })
            .limit(limit + 1)
            .batchSize(1)
            .maxTimeMS(5000);

          const collected: typeof output = [];
          let bytes = 0;

          for await (const user of users) {
            if (
              typeof user._id !== 'string' ||
              typeof user.full_name !== 'string' ||
              !Array.isArray(user.groups) ||
              !user.groups.every((group) => typeof group === 'string') ||
              typeof user.disabled !== 'boolean' ||
              !(user.updated_at instanceof Date) ||
              !Number.isFinite(user.updated_at.getTime())
            ) {
              throw new Error('Invalid user record');
            }

            const row = {
              userDetails: {
                loginName: user._id,
                fullName: user.full_name,
                groups: user.groups,
                disabled: user.disabled,
                lastUpdated: {
                  ticksSinceEpoch: (
                    BigInt(user.updated_at.getTime()) * 10000n
                  ).toString() as unknown as number,
                },
              },
            };

            bytes += Buffer.byteLength(JSON.stringify(row));

            if (collected.length >= limit || bytes > 1024 * 1024) {
              throw new RpcException({
                code: status.RESOURCE_EXHAUSTED,
                message: 'User details result exceeds limit',
              });
            }

            collected.push(row);
          }

          if (login && collected.length === 0) {
            throw new RpcException({
              code: status.NOT_FOUND,
              message: 'User not found',
            });
          }

          output = collected;
        },
        {
          readPreference: 'primary',
          readConcern: { level: 'snapshot' },
          writeConcern: { w: 'majority' },
        },
      );

      return output;
    } catch (error) {
      if (error instanceof RpcException) {
        throw error;
      }

      throw new RpcException({
        code: status.UNAVAILABLE,
        message: 'User storage unavailable',
      });
    } finally {
      await session.endSession();
    }
  }

  async changePassword(
    metadata: Metadata | undefined,
    login: string,
    currentPassword: string,
    newPassword: string,
  ): Promise<void> {
    assertUsableCredential(login, currentPassword);
    assertUsableCredential(login, newPassword);
    await this.mutate(
      metadata,
      async (session) => {
        const users = this.client.db(this.database).collection<{
          _id: string;
          password_salt: Buffer;
          password_hash: Buffer;
        }>('adapter_auth_users');
        const user = await users.findOne(
          { _id: login },
          { session, promoteBuffers: false },
        );
        const saltValue = asBuffer(user?.password_salt);
        const hashValue = asBuffer(user?.password_hash);

        if (
          !user ||
          !saltValue ||
          saltValue.length !== 16 ||
          !hashValue ||
          hashValue.length !== 64 ||
          !timingSafeEqual(
            await deriveUserHash(currentPassword, saltValue),
            hashValue,
          )
        ) {
          throw new RpcException({
            code: status.PERMISSION_DENIED,
            message: 'Invalid current password',
          });
        }

        const salt = randomBytes(16);
        const hash = await deriveUserHash(newPassword, salt);
        const result = await users.updateOne(
          {
            _id: login,
            password_salt: user.password_salt,
            password_hash: user.password_hash,
          },
          {
            $set: {
              password_salt: salt,
              password_hash: hash,
              updated_at: new Date(),
            },
          },
          { session },
        );

        if (result.matchedCount !== 1) {
          throw new RpcException({
            code: status.PERMISSION_DENIED,
            message: 'User changed during password verification',
          });
        }
      },
      false,
    );
  }

  async resetPassword(
    metadata: Metadata | undefined,
    login: string,
    password: string,
  ): Promise<void> {
    assertUsableCredential(login, password);
    await this.authorizeAdmin(metadata);
    const salt = randomBytes(16);
    const hash = await deriveUserHash(password, salt);

    await this.mutate(metadata, async (session) => {
      const result = await this.client
        .db(this.database)
        .collection<{ _id: string }>('adapter_auth_users')
        .updateOne(
          { _id: login },
          {
            $set: {
              password_salt: salt,
              password_hash: hash,
              updated_at: new Date(),
            },
          },
          { session },
        );

      if (result.matchedCount !== 1) {
        throw new RpcException({
          code: status.NOT_FOUND,
          message: 'User not found',
        });
      }
    });
  }

  async delete(metadata: Metadata | undefined, login: string): Promise<void> {
    await this.mutate(metadata, async (session) => {
      const result = await this.client
        .db(this.database)
        .collection<{ _id: string }>('adapter_auth_users')
        .deleteOne({ _id: login }, { session });

      if (result.deletedCount !== 1) {
        throw new RpcException({
          code: status.NOT_FOUND,
          message: 'User not found',
        });
      }
    });
  }

  async setDisabled(
    metadata: Metadata | undefined,
    login: string,
    disabled: boolean,
  ): Promise<void> {
    await this.mutate(metadata, async (session) => {
      const result = await this.client
        .db(this.database)
        .collection<{ _id: string }>('adapter_auth_users')
        .updateOne(
          { _id: login },
          { $set: { disabled, updated_at: new Date() } },
          { session },
        );

      if (result.matchedCount !== 1) {
        throw new RpcException({
          code: status.NOT_FOUND,
          message: 'User not found',
        });
      }
    });
  }
}

/** Existing test-gated owner wrapper. */
export class MongoUsersService extends MongoUsersCore {
  private readonly ownedClient: MongoClient;

  constructor(uri: string, database: string) {
    if (
      process.env.NODE_ENV !== 'test' ||
      process.env.MONGODB_TEST_USER_MANAGEMENT !== 'true' ||
      process.env.MONGODB_TEST_WRITE_AUTH !== 'true' ||
      process.env.MONGODB_TEST_WRITE_FENCE !== 'true' ||
      process.env.EXPERIMENTAL_WRITE_AUTH !== 'true'
    ) {
      throw new Error('Unsafe Mongo user management configuration');
    }

    const client = new MongoClient(uri, {
      readPreference: 'primary',
      promoteBuffers: true,
    });

    super(client, database);
    this.ownedClient = client;
  }

  async close(): Promise<void> {
    await this.ownedClient.close();
  }
}
