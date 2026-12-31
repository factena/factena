import { PostgresProtocolService } from '../postgres/postgres-protocol.service';
import { checkDeleteExpectedState } from './mongodb-delete-expectation';

const protocol = new PostgresProtocolService();

test('delete expected state treats deleted streams as absent', () => {
  expect(
    checkDeleteExpectedState(
      { streamIdentifier: undefined, noStream: {} },
      { revision: 3, deleted: true },
      'a',
      protocol,
    ),
  ).toBeNull();
});

test('delete expected state rejects a mismatch and tombstoned streams', () => {
  expect(() =>
    checkDeleteExpectedState(
      { streamIdentifier: undefined, noStream: {} },
      { revision: 3 },
      'a',
      protocol,
    ),
  ).toThrow();
  expect(() =>
    checkDeleteExpectedState(
      { streamIdentifier: undefined, any: {} },
      { revision: 3, tombstoned: true },
      'a',
      protocol,
    ),
  ).toThrow();
});
