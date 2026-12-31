import { status } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';

/** Match the authenticator's decoded Basic credential byte limit. */
export function assertUsableCredential(login: string, password: string): void {
  if (
    login.length === 0 ||
    login.includes(':') ||
    login.includes('\0') ||
    Buffer.from(login, 'utf8').toString('utf8') !== login ||
    Buffer.from(password, 'utf8').toString('utf8') !== password ||
    Buffer.byteLength(login, 'utf8') + 1 + Buffer.byteLength(password, 'utf8') >
      4096
  ) {
    throw new RpcException({
      code: status.INVALID_ARGUMENT,
      message: 'Invalid user',
    });
  }
}
