import { MongoClient } from 'mongodb';
import { createMongoNativeIdentity } from './mongodb-native-identity';

const capabilities = new WeakSet<object>();

/** Private composition capability; never selected by public configuration. */
export class MongoNativeWrite {
  readonly principal: ReturnType<typeof createMongoNativeIdentity>['principal'];

  constructor(
    readonly client: MongoClient,
    readonly database: string,
  ) {
    if (
      !(client instanceof MongoClient) ||
      !database ||
      typeof database !== 'string'
    ) {
      throw new Error('Invalid native Mongo write dependency');
    }

    this.principal = createMongoNativeIdentity({ client, database }).principal;
    Object.freeze(this.principal);
    capabilities.add(this);
    Object.freeze(this);
  }
}

export function isMongoNativeWrite(value: unknown): value is MongoNativeWrite {
  return typeof value === 'object' && value !== null && capabilities.has(value);
}
