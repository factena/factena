// Detached Node entrypoint. Only this process can initiate its own shutdown.
import { createServer, type AddressInfo, type Server } from 'node:net';
import { createRequire } from 'node:module';
import { once } from 'node:events';
import { join } from 'node:path';
import { root } from './process.js';

interface Runtime {
  proxyServer: Server;
  app: { close(): Promise<void> };
  unregisterShutdown(): void;
}
interface Adapter {
  bootstrap(): Promise<Runtime>;
  shutdownProbeProxy(server: Server): Promise<void>;
}

async function start() {
  const [build, socket, instance] = process.argv.slice(2);
  const reserve = createServer();

  reserve.listen(0, '127.0.0.1');
  await once(reserve, 'listening');
  process.env.INTERNAL_GRPC_URL = `127.0.0.1:${(reserve.address() as AddressInfo).port}`;
  process.env.GRPC_URL = '127.0.0.1:0';
  const adapter = createRequire(import.meta.url)(
    join(root, '.tmp', 'kcli-local', build, 'main.js'),
  ) as Adapter;

  reserve.close();
  await once(reserve, 'close');
  const runtime = await adapter.bootstrap();
  const port = (runtime.proxyServer.address() as AddressInfo).port;
  let closing = false;
  const server = createServer((client) => {
    client.on('error', () => client.destroy());
    client.setTimeout(3000, () => client.destroy());
    client.write(`${instance}:${process.pid}:${port}\n`);
    client.once('data', (command: Buffer) => {
      if (command.toString() !== `stop:${instance}\n` || closing) {
        client.end();

        return;
      }

      client.setTimeout(0);
      void shutdown().then(
        () => client.end('closed\n'),
        () => {
          client.destroy();
          process.exitCode = 1;
        },
      );
    });
  });

  async function shutdown() {
    if (closing) {
      return;
    }

    closing = true;
    server.close();
    runtime.unregisterShutdown();
    await adapter.shutdownProbeProxy(runtime.proxyServer);
    await runtime.app.close();
  }

  server.listen(socket);
  await once(server, 'listening');
  server.unref();

  const abandon = () => {
    void shutdown().catch(() => process.exit(1));
  };

  process.once('disconnect', abandon);
  process.once('message', (message) => {
    if (message === 'adopt') {
      process.off('disconnect', abandon);
      process.disconnect?.();
    }
  });

  if (!process.connected) {
    abandon();

    return;
  }

  process.send?.(port);
}

void start().catch(() => process.exit(1));
