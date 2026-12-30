import { INestMicroservice } from '@nestjs/common';
import {
  ServerInterceptor,
  ServerInterceptingCall,
  status,
} from '@grpc/grpc-js';
import { ServerFeaturesController } from '../../src/server-features/server-features.controller';
import { mongoTestWriteAuthEnabled } from '../../src/mongodb/mongodb-test-write-auth';

// Only for the disposable internal test server; this is not a public bootstrap.
const allowed = new Set([
  '/event_store.client.streams.Streams/Append',
  '/event_store.client.server_features.ServerFeatures/GetSupportedMethods',
]);

const gate: ServerInterceptor = (method, call) => {
  if (allowed.has(method.path)) {
    return new ServerInterceptingCall(call);
  }

  return new ServerInterceptingCall(call, {
    start: (next) =>
      next({
        onReceiveMetadata: () =>
          call.sendStatus({
            code: status.PERMISSION_DENIED,
            details: 'RPC unavailable',
          }),
        onReceiveMessage: () => undefined,
        onReceiveHalfClose: () => undefined,
      }),
  });
};

export function appendOnlyChannelOptions() {
  if (
    process.env.EVENT_STORE_BACKEND !== 'mongodb' ||
    !mongoTestWriteAuthEnabled()
  ) {
    throw new Error(
      'append-only test gateway requires Mongo transactional write authorization',
    );
  }

  return { interceptors: [gate] };
}

export function installAppendOnlyFeatures(app: INestMicroservice): void {
  app.get(ServerFeaturesController).getSupportedMethods = () => ({
    eventStoreServerVersion: '24.0.0',
    methods: [
      {
        methodName: 'append',
        serviceName: 'event_store.client.streams.streams',
        features: [],
      },
    ],
  });
}
