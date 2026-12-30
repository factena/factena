import 'reflect-metadata';
import { Test } from '@nestjs/testing';
import { MongoClient } from 'mongodb';
import { AppModule } from '../../src/app.module';
import { startServerRuntime, shutdownProbeProxy } from '../../src/main';
import { PRINCIPAL_SERVICE } from '../../src/security/principal.service';
import { MongoPrincipalService } from '../../src/mongodb/mongodb-principal.service';
import {
  appendOnlyChannelOptions,
  installAppendOnlyFeatures,
} from './append-only-security-gateway';

async function run() {
  const channelOptions = appendOnlyChannelOptions();

  if (
    !process.env.GRPC_TLS_CERT_FILE ||
    !process.env.GRPC_TLS_KEY_FILE ||
    !/^127\.0\.0\.1:[1-9][0-9]*$/.test(process.env.GRPC_URL ?? '') ||
    !/^127\.0\.0\.1:[1-9][0-9]*$/.test(process.env.INTERNAL_GRPC_URL ?? '') ||
    process.env.EXPERIMENTAL_READ_AUTH !== 'false' ||
    process.env.EXPERIMENTAL_USER_MANAGEMENT !== 'false' ||
    process.env.MONGODB_EXPERIMENTAL_GROUP_COMMIT !== 'false' ||
    process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE !== 'false'
  ) {
    throw new Error(
      'test server requires TLS, loopback and disabled unsafe modes',
    );
  }

  const mongo = new MongoClient(process.env.MONGODB_URI!, {
    serverSelectionTimeoutMS: 5000,
  });

  await mongo.connect();
  const module = await Test.createTestingModule({ imports: [AppModule] })
    .overrideProvider(PRINCIPAL_SERVICE)
    .useValue(new MongoPrincipalService(mongo, process.env.MONGODB_DATABASE!))
    .compile();
  const runtime = await startServerRuntime({
    createApp: (options) =>
      Promise.resolve(module.createNestMicroservice(options)),
    channelOptions,
    configureApp: installAppendOnlyFeatures,
    proxyPolicy: 'experimental-fail-closed',
  });

  process.send?.('ready');
  process.on('message', (message) => {
    if (message !== 'stop') {
      return;
    }

    void (async () => {
      runtime.unregisterShutdown();
      await shutdownProbeProxy(runtime.proxyServer, 1000);
      await runtime.app.close();
      await mongo.close();
      process.disconnect?.();
    })().catch((error) => {
      console.error(error);
      process.exit(1);
    });
  });
}

void run().catch((error) => {
  console.error(error);
  process.exit(1);
});
