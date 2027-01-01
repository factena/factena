import net from 'node:net';
import { EventEmitter } from 'node:events';
import dns from 'node:dns/promises';
import assert from 'node:assert/strict';
import { createPrivateKey, X509Certificate } from 'node:crypto';
import {
  mkdtemp,
  readFile,
  readdir,
  rm,
  stat,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import * as ingress from '../dist/env/ingress.js';

test('host accepts only a single DNS label', () => {
  assert.equal(ingress.host('my-db'), 'my-db.adapter.localhost');

  for (const name of ['', 'a.b', '*', 'abc/xyz', '-a', 'a-', 'a'.repeat(64)]) {
    assert.throws(() => ingress.host(name));
  }
});

async function isolatedHome(t) {
  const previous = process.env.HOME;
  const home = await mkdtemp(join(tmpdir(), 'kcli-ingress-'));

  process.env.HOME = home;
  t.after(async () => {
    if (previous === undefined) {
      delete process.env.HOME;
    } else {
      process.env.HOME = previous;
    }

    await rm(home, { recursive: true, force: true });
  });

  return home;
}

test('parallel issuance uses one private project CA and distinct TLS keys and SANs', async (t) => {
  const home = await isolatedHome(t);
  const names = ['postgres', 'mongodb'];
  const pairs = await Promise.all(names.map(ingress.certificate));
  const path = ingress.caPath();

  assert.ok(path.startsWith(`${home}/`));
  const ca = new X509Certificate(await readFile(path));

  assert.ok(ca.ca);
  assert.equal((await stat(dirname(path))).mode & 0o777, 0o700);
  assert.equal((await stat(join(dirname(path), 'ca.key'))).mode & 0o777, 0o600);
  assert.deepEqual((await readdir(dirname(path))).sort(), ['ca.crt', 'ca.key']);
  assert.notDeepEqual(pairs[0].key, pairs[1].key);

  for (const [i, { cert, key }] of pairs.entries()) {
    assert.ok(Buffer.isBuffer(cert) && Buffer.isBuffer(key));
    const leaf = new X509Certificate(cert);

    assert.equal(leaf.ca, false);
    assert.equal(leaf.subjectAltName, `DNS:${ingress.host(names[i])}`);
    assert.ok(leaf.verify(ca.publicKey));
    assert.ok(leaf.checkPrivateKey(createPrivateKey(key)));
  }
});

async function diagnostics(t, containers = [], existingHome) {
  const home = existingHome ?? (await isolatedHome(t));
  const path = process.env.PATH;
  const log = join(home, 'calls');

  t.after(() => {
    process.env.PATH = path;
  });
  process.env.PATH = home;
  t.mock.method(dns, 'lookup', async () => [
    { address: '127.0.0.1' },
    { address: '::1' },
  ]);
  const script = `#!/bin/sh
printf '%s %s\n' "\${0##*/}" "$*" >> "$HOME/calls"
case "$*" in
  version*) echo 28.1.0 ;;
  'ps '*) echo '${containers.length ? 'id' : ''}' ;;
  'inspect '*) echo '${JSON.stringify(containers)}' ;;
  *'get deployment traefik'*) echo 1 ;;
  *) exit 99 ;;
esac`;

  for (const bin of ['docker', 'kubectl', 'openssl']) {
    await writeFile(join(home, bin), script, { mode: 0o700 });
  }

  return () => readFile(log, 'utf8');
}

test('setup diagnoses missing bridge and CA without changing anything', async (t) => {
  const calls = await diagnostics(t);

  await assert.rejects(ingress.setup('dev', false), /8443.*CA.*setup --apply/s);
  const log = await calls();

  assert.match(log, /kubectl --context k3d-dev .*get deployment traefik/);
  assert.match(log, /docker ps /);
  assert.doesNotMatch(log, /docker (run|start|rm)|openssl req|kubectl .*apply/);
  await assert.rejects(stat(dirname(ingress.caPath())), { code: 'ENOENT' });
});

function bridge() {
  const ports = {
    '8443/tcp': ['127.0.0.1', '::1'].map((HostIp) => ({
      HostIp,
      HostPort: '8443',
    })),
  };

  return {
    Config: {
      Labels: { 'io.kcli.ingress': 'k3d-dev' },
      Image: 'alpine/socat:latest',
      Entrypoint: ['socat'],
      Cmd: ['TCP4-LISTEN:8443,reuseaddr,fork', 'TCP4:k3d-dev-server-0:443'],
    },
    HostConfig: { NetworkMode: 'k3d-dev', PortBindings: ports },
    State: { Running: true },
    NetworkSettings: { Ports: structuredClone(ports) },
  };
}

test('setup rejects other bridge commands even with matching labels', async (t) => {
  const container = bridge();

  container.Config.Entrypoint = ['other'];
  await diagnostics(t, [container]);
  await assert.rejects(ingress.setup('dev', false), /unsichere/);
});

test('setup rejects LAN exposure in live bindings', async (t) => {
  const container = bridge();

  container.NetworkSettings.Ports['8443/tcp'][0].HostIp = '0.0.0.0';
  await diagnostics(t, [container]);
  await assert.rejects(ingress.setup('dev', false), /Loopback-Bridge/);
});

test('setup reads the existing CA and checks both loopback addresses', async (t) => {
  const home = await isolatedHome(t);

  await ingress.certificate('example');
  await diagnostics(t, [bridge()], home);
  const probes = [];

  t.mock.method(console, 'error', () => {});
  t.mock.method(net, 'connect', (port, ip) => {
    probes.push([port, ip]);
    const socket = Object.assign(new EventEmitter(), {
      setTimeout() {},
      destroy() {},
    });

    queueMicrotask(() => socket.emit('connect'));

    return socket;
  });
  await ingress.setup('dev', false);
  assert.deepEqual(probes, [
    [8443, '127.0.0.1'],
    [8443, '::1'],
  ]);
});

test('refuses CA certificate symlinks before issuing another key', async (t) => {
  const home = await isolatedHome(t);

  await ingress.certificate('first');
  const path = ingress.caPath();
  const copy = join(home, 'elsewhere');

  await writeFile(copy, await readFile(path));
  await rm(path);
  await symlink(copy, path);
  await assert.rejects(ingress.certificate('second'), /Unsichere CA/);
});
