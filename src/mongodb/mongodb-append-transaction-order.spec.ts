import { ClientSession, Db } from 'mongodb';
import { appendInTransaction } from './mongodb-append-transaction';

describe('append transaction fence ordering', () => {
  it('reserves the counter and both authorization fences before a mismatch', async () => {
    const calls: string[] = [];
    const session = {} as ClientSession;
    const db = {
      collection: (name: string) => ({
        findOneAndUpdate: () => {
          calls.push(name);

          return Promise.resolve({ value: 1 });
        },
        updateOne: (
          filter: { _id: string },
          _update: unknown,
          options: { session: ClientSession },
        ) => {
          expect(options.session).toBe(session);
          calls.push(`${name}:${filter._id}`);

          return Promise.resolve();
        },
        findOne: () => {
          calls.push(name);

          return Promise.resolve({ revision: 1 });
        },
      }),
    } as unknown as Db;
    const result = await appendInTransaction(
      session,
      db,
      { streamIdentifier: undefined, noStream: {} },
      '$$orders',
      [],
      null,
      true,
    );

    expect(result.wrongExpectedVersion).toBeDefined();
    expect(calls).toEqual([
      'counters',
      'authorization_global_fence:security',
      'authorization_fences:orders',
      'streams',
    ]);
  });
});
