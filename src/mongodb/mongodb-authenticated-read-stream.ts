import { RpcException } from '@nestjs/microservices';
import { ReadReq } from '../interfaces/streams';
import { toNumber } from './mongodb-values';

function authenticatedReadRawStream(options: ReadReq['options']): string {
  const bytes = options?.stream?.streamIdentifier?.streamName;

  return options?.all && !options.stream
    ? '$all'
    : bytes
      ? Buffer.from(bytes).toString('utf8')
      : '';
}

export function authenticatedReadStream(
  request: ReadReq,
  denied: () => RpcException,
): { stream: string; isMeta: boolean } {
  const options = request.options;
  const raw = authenticatedReadRawStream(options);
  const count = options?.count === undefined ? NaN : toNumber(options.count);

  if (
    !raw ||
    (options?.all && options.stream) ||
    options?.subscription ||
    options?.resolveLinks ||
    !Number.isSafeInteger(count) ||
    count < 1 ||
    count > 1000
  ) {
    throw denied();
  }

  const isMeta = raw.startsWith('$$');
  const stream = isMeta ? raw.slice(2) : raw;

  if (!stream) {
    throw denied();
  }

  return { stream, isMeta };
}
