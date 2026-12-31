import { AppendReq } from '../interfaces/streams';

export function isGroupAppendEligible(
  secured: boolean,
  streamName: string,
  options: NonNullable<AppendReq['options']>,
  count: number,
): boolean {
  return (
    !secured &&
    !streamName.startsWith('$') &&
    options.any !== undefined &&
    options.revision === undefined &&
    options.noStream === undefined &&
    options.streamExists === undefined &&
    count === 1
  );
}

export function requestedWriteAuthorization(): boolean {
  return (
    (process.env.MONGODB_TEST_WRITE_AUTH !== undefined &&
      process.env.MONGODB_TEST_WRITE_AUTH !== 'false') ||
    (process.env.EXPERIMENTAL_WRITE_AUTH !== undefined &&
      process.env.EXPERIMENTAL_WRITE_AUTH !== 'false')
  );
}
