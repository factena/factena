import { ClientSession, Db } from 'mongodb';
import { appendInTransaction } from './mongodb-append-transaction';

describe('numeric retry work limit', () => {
  it('rejects a matching legacy retry without stream provenance', async () => {
    const db = {
      collection: (name: string) => {
        if (name === 'counters') {
          return { findOneAndUpdate: () => Promise.resolve({ value: 3 }) };
        }

        if (name === 'streams') {
          return {
            findOne: (filter: { _id: string }) =>
              Promise.resolve(filter._id === 'legacy' ? { revision: 1 } : null),
          };
        }

        if (name === 'retention') {
          return { findOne: () => Promise.resolve(null) };
        }

        return {
          find: () => ({
            sort: () => ({
              toArray: () =>
                Promise.resolve([
                  { revision: 1, eventId: 'event', position: 2 },
                ]),
            }),
          }),
          countDocuments: () => Promise.resolve(2),
        };
      },
    } as unknown as Db;
    const result = await appendInTransaction(
      {} as ClientSession,
      db,
      { revision: 0 } as never,
      'legacy',
      [{ id: { string: 'event' } }] as never,
      null,
    );

    expect(result.wrongExpectedVersion).toBeDefined();
  });

  it.each([
    ['missing row marker', { revision: 1, eventId: 'event', position: 2 }],
    [
      'unknown row marker',
      { revision: 1, eventId: 'event', position: 2, retryProvenance: 2 },
    ],
    [
      'wrong revision',
      { revision: 2, eventId: 'event', position: 2, retryProvenance: 1 },
    ],
    [
      'wrong identity',
      { revision: 1, eventId: 'other', position: 2, retryProvenance: 1 },
    ],
    ['missing position', { revision: 1, eventId: 'event', retryProvenance: 1 }],
    [
      'unsafe position',
      {
        revision: 1,
        eventId: 'event',
        position: Number.MAX_SAFE_INTEGER + 1,
        retryProvenance: 1,
      },
    ],
    ['missing row', null],
  ])('rejects a marked stream with %s', async (_label, row) => {
    const db = {
      collection: (name: string) => {
        if (name === 'counters') {
          return { findOneAndUpdate: () => Promise.resolve({ value: 3 }) };
        }

        if (name === 'streams') {
          return {
            findOne: (filter: { _id: string }) =>
              Promise.resolve(
                filter._id === 'marked'
                  ? { revision: 1, retryProvenance: 1 }
                  : null,
              ),
          };
        }

        if (name === 'retention') {
          return { findOne: () => Promise.resolve(null) };
        }

        return {
          find: () => ({
            sort: () => ({ toArray: () => Promise.resolve(row ? [row] : []) }),
          }),
        };
      },
    } as unknown as Db;
    const result = await appendInTransaction(
      {} as ClientSession,
      db,
      { revision: 0 } as never,
      'marked',
      [{ id: { string: 'event' } }] as never,
      null,
    );

    expect(result.wrongExpectedVersion).toBeDefined();
  });

  it.each([null, 0, 2, '1'])(
    'rejects unknown stream provenance %p',
    async (marker) => {
      const find = jest.fn();
      const db = {
        collection: (name: string) => {
          if (name === 'counters') {
            return { findOneAndUpdate: () => Promise.resolve({ value: 3 }) };
          }

          if (name === 'streams') {
            return {
              findOne: () =>
                Promise.resolve({ revision: 1, retryProvenance: marker }),
            };
          }

          return { find };
        },
      } as unknown as Db;
      const result = await appendInTransaction(
        {} as ClientSession,
        db,
        { revision: 0 } as never,
        'legacy',
        [{ id: { string: 'event' } }] as never,
        null,
      );

      expect(result.wrongExpectedVersion).toBeDefined();
      expect(find).not.toHaveBeenCalled();
    },
  );

  it('recognizes a short retry in a proven large history without counting the history', async () => {
    const countDocuments = jest.fn();
    const find = jest.fn().mockReturnValue({
      sort: () => ({
        toArray: () =>
          Promise.resolve([
            { revision: 1, eventId: 'event', position: 2, retryProvenance: 1 },
          ]),
      }),
    });
    const db = {
      collection: (name: string) => {
        if (name === 'counters') {
          return { findOneAndUpdate: () => Promise.resolve({ value: 100002 }) };
        }

        if (name === 'streams') {
          return {
            findOne: (filter: { _id: string }) =>
              Promise.resolve(
                filter._id === 'large'
                  ? { revision: 100000, retryProvenance: 1 }
                  : null,
              ),
          };
        }

        if (name === 'retention') {
          return { findOne: () => Promise.resolve(null) };
        }

        return { find, countDocuments };
      },
    } as unknown as Db;
    const result = await appendInTransaction(
      {} as ClientSession,
      db,
      { revision: 0 } as never,
      'large',
      [{ id: { string: 'event' } }] as never,
      null,
    );

    expect(result.success?.currentRevision).toBe(1);
    expect(result.success?.position?.commitPosition).toBe(2);
    expect(countDocuments).not.toHaveBeenCalled();
  });

  it('fails closed without scanning an oversized history', async () => {
    const countDocuments = jest.fn().mockResolvedValue(0);
    const db = {
      collection: (name: string) => {
        if (name === 'counters') {
          return { findOneAndUpdate: () => Promise.resolve({ value: 1 }) };
        }

        if (name === 'streams') {
          return {
            findOne: (filter: { _id: string }) =>
              Promise.resolve(
                filter._id === 'large' ? { revision: 4096 } : null,
              ),
          };
        }

        if (name === 'retention') {
          return { findOne: () => Promise.resolve(null) };
        }

        return { countDocuments };
      },
    } as unknown as Db;
    const result = await appendInTransaction(
      {} as ClientSession,
      db,
      { revision: 0 } as never,
      'large',
      [{ id: { string: 'event' } }] as never,
      null,
    );

    expect(result.wrongExpectedVersion).toBeDefined();
    expect(countDocuments).not.toHaveBeenCalled();
  });
});
