import { Controller, Inject } from '@nestjs/common';
import { Metadata, status } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';
import { from, mergeMap, Observable } from 'rxjs';
import {
  CreateReq,
  DetailsReq,
  DetailsResp,
  UsersControllerMethods,
} from '../interfaces/users';
import { MongoNativeIdentity } from './mongodb-native-identity';
import { assertUsableCredential } from './mongodb-user-credential-bounds';

/** Explicit composition only; never registered by public bootstrap. */
export const MONGO_NATIVE_IDENTITY = Symbol('MONGO_NATIVE_IDENTITY');

function invalid(): never {
  throw new RpcException({
    code: status.INVALID_ARGUMENT,
    message: 'Invalid user',
  });
}

function validLogin(login: unknown): login is string {
  return typeof login === 'string' && login.length > 0 && !login.includes(':');
}

function validGroups(groups: unknown): groups is string[] {
  return (
    Array.isArray(groups) &&
    groups.every((group) => typeof group === 'string' && group.length > 0)
  );
}

@Controller()
@UsersControllerMethods()
export class MongoNativeUsersController {
  constructor(
    @Inject(MONGO_NATIVE_IDENTITY)
    private readonly identity: MongoNativeIdentity,
  ) {}

  async create(
    request: CreateReq,
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    const o = request?.options;

    if (
      !o ||
      !validLogin(o.loginName) ||
      !o.fullName ||
      !o.password ||
      !validGroups(o.groups ?? [])
    ) {
      invalid();
    }

    assertUsableCredential(o.loginName, o.password);
    await this.identity.users.create(metadata, {
      ...o,
      groups: o.groups ?? [],
    });

    return {};
  }

  async update(
    request: {
      options?: { loginName: string; fullName: string; groups: string[] };
    },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    const o = request?.options;

    if (
      !o ||
      !validLogin(o.loginName) ||
      !o.fullName ||
      !validGroups(o.groups ?? [])
    ) {
      invalid();
    }

    await this.identity.users.update(metadata, {
      ...o,
      groups: o.groups ?? [],
    });

    return {};
  }

  async delete(
    request: { options?: { loginName: string } },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    const login = request?.options?.loginName;

    if (!validLogin(login)) {
      invalid();
    }

    await this.identity.users.delete(metadata, login);

    return {};
  }

  async disable(
    request: { options?: { loginName: string } },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    const login = request?.options?.loginName;

    if (!validLogin(login)) {
      invalid();
    }

    await this.identity.users.disable(metadata, login);

    return {};
  }

  async enable(
    request: { options?: { loginName: string } },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    const login = request?.options?.loginName;

    if (!validLogin(login)) {
      invalid();
    }

    await this.identity.users.setDisabled(metadata, login, false);

    return {};
  }

  details(request: DetailsReq, metadata?: Metadata): Observable<DetailsResp> {
    return from(
      this.identity.users.details(metadata, request?.options?.loginName || ''),
    ).pipe(mergeMap((rows) => from(rows)));
  }

  async changePassword(
    request: {
      options?: {
        loginName: string;
        currentPassword: string;
        newPassword: string;
      };
    },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    const o = request?.options;

    if (
      !o ||
      !validLogin(o.loginName) ||
      !o.currentPassword ||
      !o.newPassword
    ) {
      invalid();
    }

    assertUsableCredential(o.loginName, o.currentPassword);
    assertUsableCredential(o.loginName, o.newPassword);
    await this.identity.users.changePassword(
      metadata,
      o.loginName,
      o.currentPassword,
      o.newPassword,
    );

    return {};
  }

  async resetPassword(
    request: { options?: { loginName: string; newPassword: string } },
    metadata?: Metadata,
  ): Promise<Record<string, never>> {
    const o = request?.options;

    if (!o || !validLogin(o.loginName) || !o.newPassword) {
      invalid();
    }

    assertUsableCredential(o.loginName, o.newPassword);
    await this.identity.users.resetPassword(
      metadata,
      o.loginName,
      o.newPassword,
    );

    return {};
  }
}
