import type { Document } from 'mongodb';
import type { DeleteReq } from '../interfaces/streams';
import { StreamDeletedServiceError } from '../event-store/event-store.errors';
import { PostgresProtocolService } from '../postgres/postgres-protocol.service';
import { matchesExpectedStreamState } from './mongodb-append-expectation';
import { safeInteger, toNumber } from './mongodb-values';

export function checkDeleteExpectedState(
  options: NonNullable<DeleteReq['options']>,
  state: Document | null,
  streamName: string,
  protocol: PostgresProtocolService,
): number | null {
  if (state?.tombstoned) {
    throw new StreamDeletedServiceError(streamName);
  }

  const current =
    state?.revision === undefined || state.deleted
      ? null
      : safeInteger(state.revision);
  const expected =
    options.revision === undefined ? undefined : toNumber(options.revision);

  if (!matchesExpectedStreamState(options, current, expected)) {
    throw protocol.createWrongExpectedVersionError(
      streamName,
      expected,
      current,
    );
  }

  return current;
}
