import { readFileSync } from 'node:fs';
import * as http2 from 'node:http2';
import type { GrpcMethodDescriptor } from './trace-grpc.js';

export function parseEnvironmentEndpoint(value: string) {
  try {
    const url = new URL(value);

    if (url.protocol !== 'kurrentdb:' || !url.port || url.username || url.password) {
      throw new Error();
    }

    if (url.search === '?tls=false' && url.hostname === '127.0.0.1') {
      return { url };
    }

    const caPath = url.searchParams.get('tlsCaFile');

    if (url.searchParams.size !== 2 || url.searchParams.get('tls') !== 'true' || !caPath) {
      throw new Error();
    }

    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- CA path from the managed environment resolver.
    return { url, ca: readFileSync(caPath) };
  } catch {
    throw new Error('Invalid environment trace endpoint or unavailable TLS CA.');
  }
}

// Traefik routes by :authority as well as TLS SNI. Terminate h2c on loopback
// rather than passing the client's HPACK-encoded loopback authority through.
export function createIngressProxy(
  url: URL,
  ca: Buffer,
  methods: GrpcMethodDescriptor[],
  suppress: (type: string) => boolean,
  info: (message: string) => void,
) {
  const server = http2.createServer();
  const sessions = new Map<http2.Http2Session, http2.ClientHttp2Session>();

  server.on('session', client => {
    const upstream = http2.connect(`https://${url.host}`, {
      servername: url.hostname, ca, rejectUnauthorized: true,
    });

    sessions.set(client, upstream);
    client.on('close', () => {
      sessions.delete(client);
      upstream.destroy();
    });
    upstream.on('error', () => console.warn('[trace] TLS upstream error'));
    upstream.on('close', () => client.destroy());
  });
  server.on('stream', (client: http2.ServerHttp2Stream, headers: http2.IncomingHttpHeaders) => {
    const upstream = client.session && sessions.get(client.session);
    const cancel = () => client.close(http2.constants.NGHTTP2_CANCEL);

    client.on('error', () => console.warn('[trace] client stream error'));

    if (!upstream || upstream.closed || upstream.destroyed) {
      return cancel();
    }

    const method = methods.find(m => m.path === headers[':path']);

    if (!suppress('HEADERS')) {
      info(`[trace] client->upstream HTTP/2 HEADERS stream=${client.id} method=${method?.label ?? 'unknown'}`);
    }

    let request: http2.ClientHttp2Stream;

    try {
      const outgoing = { ...headers, ':scheme': 'https', ':authority': url.host };

      delete outgoing.host;
      request = upstream.request(outgoing, { endStream: false });
    } catch {
      return cancel();
    }

    request.on('error', cancel);
    request.on('aborted', cancel);
    client.on('close', () => request.close());
    let trailers: http2.IncomingHttpHeaders = {};

    request.on('trailers', values => { trailers = values; });
    request.on('response', response => {
      if (client.destroyed || client.closed) {
        return;
      }

      client.respond(response, { waitForTrailers: true });
      client.on('wantTrailers', () => {
        if (!client.destroyed && !client.closed) {
          client.sendTrailers(trailers);
        }
      });
      request.pipe(client);
    });

    if (!suppress('DATA')) {
      client.on('data', (chunk: Buffer) => info(`[trace] client->upstream HTTP/2 DATA stream=${client.id} length=${chunk.length}`));
      request.on('data', (chunk: Buffer) => info(`[trace] upstream->client HTTP/2 DATA stream=${client.id} length=${chunk.length}`));
    }

    client.pipe(request);
  });

  return {
    server,
    shutdown() {
      for (const session of sessions.keys()) {
        session.destroy();
      }
    },
  };
}
