import { MongoClient } from 'mongodb';
import { MongoPrincipalService } from './mongodb-principal.service';
import { MongoUsersCore } from './mongodb-users.service';

/** Internal identity building block. This is not a public security mode. */
export interface MongoNativeIdentity {
  readonly principal: MongoPrincipalService;
  readonly users: MongoUsersCore;
}

export function createMongoNativeIdentity(options: {
  readonly client: MongoClient;
  readonly database: string;
}): MongoNativeIdentity {
  return Object.freeze({
    principal: new MongoPrincipalService(options.client, options.database),
    users: new MongoUsersCore(options.client, options.database),
  });
}
