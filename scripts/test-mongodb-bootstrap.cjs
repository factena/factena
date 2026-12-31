'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { spawn, execFileSync } = require('node:child_process');
const net = require('node:net');
const tls = require('node:tls');
const { scryptSync, randomBytes } = require('node:crypto');
const { GenericContainer, Wait } = require('testcontainers');
const { MongoClient } = require('mongodb');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
// Test clients and ordinary children must never inherit a disabled verifier.
delete process.env.NODE_TLS_REJECT_UNAUTHORIZED;

// Every fixture owns its CA, key, container and temporary directory.
async function startTlsMongo() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mongo-bootstrap-tls-'));
  const ca = path.join(dir, 'ca.pem');
  const serverKey = path.join(dir, 'server.key');
  const serverCert = path.join(dir, 'server.crt');
  const serverPem = path.join(dir, 'server.pem');
  const csr = path.join(dir, 'server.csr');
  const config = path.join(dir, 'extensions.cnf');
  let container;
  try {
    // Fixture-only paths inside the newly created private directory.
    // oxlint-disable-next-line security/detect-non-literal-fs-filename
    fs.writeFileSync(config, 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n', { mode: 0o600 });
    const openssl = (args) => execFileSync('openssl', args, { stdio: 'ignore', timeout: 30000 });
    openssl(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', path.join(dir, 'ca.key'), '-out', ca, '-days', '1', '-subj', '/CN=Disposable Mongo Test CA']);
    openssl(['req', '-newkey', 'rsa:2048', '-nodes', '-keyout', serverKey, '-out', csr, '-subj', '/CN=localhost']);
    openssl(['x509', '-req', '-in', csr, '-CA', ca, '-CAkey', path.join(dir, 'ca.key'), '-CAcreateserial', '-out', serverCert, '-days', '1', '-extfile', config]);
    // These keys and certificates were generated solely for this private fixture.
    // oxlint-disable-next-line security/detect-non-literal-fs-filename
    fs.writeFileSync(serverPem, Buffer.concat([fs.readFileSync(serverKey), fs.readFileSync(serverCert)]), { mode: 0o600 });
    container = await new GenericContainer('mongo@sha256:8bb4442761a63a8dda452744082cdac9644b429807eb977b42324a63cef59ca4')
      .withCopyFilesToContainer([{ source: serverPem, target: '/tmp/mongo-server.pem', mode: 0o644 }, { source: ca, target: '/tmp/mongo-ca.pem', mode: 0o644 }])
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all', '--setParameter', 'enableTestCommands=1', '--tlsMode', 'requireTLS', '--tlsCertificateKeyFile', '/tmp/mongo-server.pem', '--tlsCAFile', '/tmp/mongo-ca.pem', '--tlsAllowConnectionsWithoutCertificates'])
      .withExposedPorts(27017).withWaitStrategy(Wait.forLogMessage('Waiting for connections')).start();
    const init = await container.exec(['mongosh', '--quiet', '--tls', '--tlsCAFile', '/tmp/mongo-ca.pem', '--host', 'localhost', '--eval', "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); const deadline=Date.now()+30000; while (!db.hello().isWritablePrimary) { if (Date.now()>deadline) quit(1); sleep(200); }"]);
    assert.equal(init.exitCode, 0, 'TLS replica-set initialization failed');
    // Reject a non-loopback container host rather than accidentally connecting elsewhere.
    const host = container.getHost();
    assert.ok(host === 'localhost' || host === '127.0.0.1', 'expected a local disposable container');
    const uri = `mongodb://${host}:${container.getMappedPort(27017)}/?tls=true&tlsCAFile=${encodeURIComponent(ca)}&directConnection=true`;
    return { uri, ca, async close() { try { await container.stop(); } finally { fs.rmSync(dir, { recursive: true, force: true }); } } };
  } catch (error) {
    try { await container?.stop(); } finally { fs.rmSync(dir, { recursive: true, force: true }); }
    throw error;
  }
}

// The CLI must accept the URI only through a private file, never the environment.
test('private URI file reaches MongoDB rather than being rejected as input', { timeout: 20000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mongo-bootstrap-'));
  const file = path.join(dir, 'uri');
  // Fixture path inside a freshly created private temporary directory.
  // oxlint-disable-next-line security/detect-non-literal-fs-filename
  fs.writeFileSync(file, 'mongodb://127.0.0.1:1/?tls=true&directConnection=true', { mode: 0o600 });
  try {
    const env = { ...process.env, MONGODB_DATABASE: 'test' };
    delete env.MONGODB_URI;
    const child = spawn(process.execPath, ['scripts/bootstrap-mongodb-admin.cjs', '--uri-file', file, 'root', 'Administrator'], { env, stdio: ['pipe', 'pipe', 'pipe'] });
    const started = Date.now();
    const done = new Promise((resolve, reject) => { child.on('error', reject); child.on('close', resolve); });
    child.stdin.end('fixture password');
    assert.equal(await done, 1);
    assert.ok(Date.now() - started >= 5000, 'expected a connection attempt from the private URI');
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('rejects unsafe URI files and legacy URI environment without revealing secrets', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mongo-bootstrap-'));
  const file = path.join(dir, 'uri');
  const link = path.join(dir, 'link');
  const secret = randomBytes(24).toString('hex');
  const uri = `mongodb://user:${secret}@127.0.0.1:1`;
  // Fixture paths inside a freshly created private temporary directory.
  // oxlint-disable-next-line security/detect-non-literal-fs-filename
  fs.writeFileSync(file, uri, { mode: 0o600 });
  // oxlint-disable-next-line security/detect-non-literal-fs-filename
  fs.symlinkSync(file, link);
  const env = { ...process.env, MONGODB_DATABASE: 'test' };
  delete env.MONGODB_URI;
  async function invoke(target, extraEnv = {}) {
    const started = Date.now();
    const child = spawn(process.execPath, ['scripts/bootstrap-mongodb-admin.cjs', '--uri-file', target, 'root', 'Administrator'], { env: { ...env, ...extraEnv }, stdio: ['pipe', 'pipe', 'pipe'] });
    if (process.platform === 'linux') {
      // Inspect the actual spawned process, not just the intended arguments.
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const cmdline = fs.readFileSync(`/proc/${child.pid}/cmdline`, 'utf8');
      assert.ok(!cmdline.includes(secret), 'secret in child process argv');
    }
    let output = '';
    child.stdout.on('data', (b) => { output += b; });
    child.stderr.on('data', (b) => { output += b; });
    const done = new Promise((resolve, reject) => { child.on('error', reject); child.on('close', resolve); });
    child.stdin.end('fixture password');
    assert.equal(await done, 1);
    assert.ok(Date.now() - started < 5000, 'input should be rejected before connecting');
    assert.ok(!output.includes(secret), 'URI secret in output');
    assert.ok(!output.includes('fixture password'), 'password in output');
    assert.ok(!output.includes(dir), 'fixture path in output');
    assert.equal(output.trim(), 'Experimental MongoDB bootstrap failed; outcome may be unknown. Do not retry blindly.');
  }
  try {
    // Both paths refer to the private test fixture created above.
    // oxlint-disable-next-line security/detect-non-literal-fs-filename
    fs.chmodSync(file, 0o644);
    await invoke(file);
    // oxlint-disable-next-line security/detect-non-literal-fs-filename
    fs.chmodSync(file, 0o600);
    await invoke(link);
    await invoke(file, { MONGODB_URI: uri });
    // oxlint-disable-next-line security/detect-non-literal-fs-filename
    fs.writeFileSync(file, 'x'.repeat(8193));
    await invoke(file);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

async function run(uri, db, login = 'root', secrets = [], password = 'fixture password', extraEnv = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mongo-bootstrap-'));
  const file = path.join(dir, 'uri');
  // Fixture path inside a freshly created private temporary directory.
  // oxlint-disable-next-line security/detect-non-literal-fs-filename
  fs.writeFileSync(file, uri, { mode: 0o600 });
  const args = ['scripts/bootstrap-mongodb-admin.cjs', '--uri-file', file, login, 'Administrator'];
  const env = { ...process.env, ...extraEnv, MONGODB_DATABASE: db };
  delete env.MONGODB_URI;
  try {
    for (const secret of secrets) {
      assert.ok(!JSON.stringify(args).includes(secret));
      assert.ok(!JSON.stringify(env).includes(secret));
    }
    const result = await new Promise((resolve, reject) => {
      const child = spawn(process.execPath, args, { env, stdio: ['pipe', 'pipe', 'pipe'] });
      const timer = setTimeout(() => child.kill('SIGKILL'), 20000);
      if (process.platform === 'linux') {
        // Inspect only the PID of the child process just spawned by this test.
        // oxlint-disable-next-line security/detect-non-literal-fs-filename
        const proc = fs.readFileSync(`/proc/${child.pid}/cmdline`, 'utf8') + fs.readFileSync(`/proc/${child.pid}/environ`, 'utf8');
        for (const secret of secrets) assert.ok(!proc.includes(secret), 'secret in child process metadata');
      }
      let output = '';
      child.stdout.on('data', (b) => { output += b; });
      child.stderr.on('data', (b) => { output += b; });
      child.on('error', (error) => { clearTimeout(timer); reject(error); });
      child.on('close', (code) => { clearTimeout(timer); resolve({ code, output }); });
      child.stdin.end(password);
    });
    for (const secret of secrets) assert.ok(!result.output.includes(secret), 'secret in output');
    return result;
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
}

test('SRV TLS defaults and explicit overrides use effective driver options offline', () => {
  const { verifiedClient } = require('./bootstrap-mongodb-admin.cjs');
  assert.equal(verifiedClient('mongodb+srv://example.com/').options.tls, true);
  assert.throws(() => verifiedClient('mongodb+srv://example.com/?tls=false'));
  assert.throws(() => verifiedClient('mongodb+srv://example.com/?tls=true&SSL=false'));
  assert.throws(() => verifiedClient('mongodb+srv://example.com/?tlsInsecure=true'));
});

test('ambiguous TLS URI options fail before network', { timeout: 30000 }, async () => {
  let connections = 0;
  const server = net.createServer((socket) => { connections++; socket.destroy(); });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    for (const query of ['tls=true&TLS=true', 'tls=true&ssl=true', 'tls=true&%74ls=true', 'tls=true&TLS=false', 'tls=true&tlsCAFile=a&TLSCAFILE=b', 'tls=true&SeRvErNaMe=other.example', 'tls=true&%73ervername=other.example', 'tls=true#fragment']) {
      const before = connections;
      const result = await run(`mongodb://127.0.0.1:${server.address().port}/?${query}`, 'offline');
      assert.equal(result.code, 1);
      assert.equal(connections, before, `network reached for ${query}`);
    }
  } finally { await new Promise((resolve) => server.close(resolve)); }
});

// Observe connection attempts at a private loopback proxy, while allowing a broken
// policy to reach only this test's disposable MongoDB. Inspect the database even
// when a policy assertion fails, then report all violated requirements together.
for (const [label, option, extraEnv] of [
  ['plaintext', 'plaintext', {}],
  ['tlsInsecure=true', 'tlsInsecure=true', {}],
  ['tlsAllowInvalidCertificates=true', 'tlsAllowInvalidCertificates=true', {}],
  ['tlsAllowInvalidHostnames=true', 'tlsAllowInvalidHostnames=true', {}],
  ['servername override', 'servername=other.example', {}],
  ['NODE_TLS_REJECT_UNAUTHORIZED=0', '', { NODE_TLS_REJECT_UNAUTHORIZED: '0' }],
]) {
  test(`TLS policy preflight rejects ${label}`, { timeout: 90000 }, async () => {
    const fixture = await startTlsMongo();
    const client = new MongoClient(fixture.uri);
    const sockets = new Set();
    let connections = 0;
    const target = new URL(fixture.uri);
    const proxy = net.createServer((incoming) => {
      connections++;
      const outgoing = net.connect(Number(target.port), target.hostname);
      sockets.add(incoming); sockets.add(outgoing);
      incoming.on('close', () => sockets.delete(incoming));
      outgoing.on('close', () => sockets.delete(outgoing));
      incoming.on('error', () => outgoing.destroy());
      outgoing.on('error', () => incoming.destroy());
      incoming.pipe(outgoing).pipe(incoming);
    });
    try {
      await new Promise((resolve, reject) => { proxy.once('error', reject); proxy.listen(0, '127.0.0.1', resolve); });
      const base = `mongodb://127.0.0.1:${proxy.address().port}/?`;
      const uri = option === 'plaintext' ? `${base}directConnection=true` :
        `${base}tls=true&tlsCAFile=${encodeURIComponent(fixture.ca)}&directConnection=true${option ? `&${option}` : ''}`;
      const db = client.db('bootstrap_policy');
      const result = await run(uri, db.databaseName, 'root', ['fixture password'], 'fixture password', extraEnv);
      const collections = await db.listCollections({ name: { $in: ['adapter_auth_users', 'adapter_auth_bootstrap'] } }).toArray();
      const violations = [];
      if (connections !== 0) violations.push('connected before preflight rejection');
      if (result.code !== 1) violations.push('did not reject');
      if (result.output.trim() !== 'Experimental MongoDB bootstrap failed; outcome may be unknown. Do not retry blindly.') violations.push('non-generic output');
      if (collections.length !== 0) violations.push('bootstrap data or collections created');
      assert.deepEqual(violations, [], 'insecure configuration must be rejected before network');
    } finally {
      for (const socket of sockets) socket.destroy();
      await new Promise((resolve) => proxy.close(resolve));
      try { await client.close(); } finally { await fixture.close(); }
    }
  });
}

test('offline bootstrap commits one compatible administrator once', { timeout: 120000 }, async () => {
  const fixture = await startTlsMongo();
  let client;
  try {
    const uri = fixture.uri;
    const endpoint = new URL(uri);
    async function rejectedHandshake(options) {
      await assert.rejects(new Promise((resolve, reject) => {
        const socket = tls.connect({ host: endpoint.hostname, port: Number(endpoint.port), ...options });
        socket.setTimeout(3000, () => socket.destroy(new Error('TLS handshake timed out')));
        socket.once('secureConnect', () => { socket.destroy(); resolve(); });
        socket.once('error', reject);
      }), (error) => ['UNABLE_TO_VERIFY_LEAF_SIGNATURE', 'SELF_SIGNED_CERT_IN_CHAIN', 'ERR_TLS_CERT_ALTNAME_INVALID'].includes(error.code));
    }
    await rejectedHandshake({ servername: 'localhost' });
    // The CA belongs to the disposable TLS fixture above.
    // oxlint-disable-next-line security/detect-non-literal-fs-filename
    await rejectedHandshake({ ca: fs.readFileSync(fixture.ca), servername: 'invalid.fixture' });
    client = new MongoClient(uri, { promoteBuffers: true });
    const db = client.db('bootstrap_test');
    const wrongCaUri = uri.replace(/&tlsCAFile=[^&]+/, '');
    assert.equal((await run(wrongCaUri, 'bootstrap_wrong_ca')).code, 1);
    assert.equal((await client.db('bootstrap_wrong_ca').listCollections().toArray()).length, 0);
    let wrongHostConnections = 0;
    const proxy = net.createServer((incoming) => {
      wrongHostConnections++;
      const outgoing = net.connect(Number(endpoint.port), endpoint.hostname);
      incoming.on('error', () => outgoing.destroy());
      outgoing.on('error', () => incoming.destroy());
      incoming.pipe(outgoing).pipe(incoming);
    });
    await new Promise((resolve, reject) => { proxy.once('error', reject); proxy.listen(0, '127.0.0.2', resolve); });
    try {
      const wrongHostUri = `mongodb://127.0.0.2:${proxy.address().port}/?tls=true&tlsCAFile=${encodeURIComponent(fixture.ca)}&directConnection=true`;
      assert.equal((await run(wrongHostUri, 'bootstrap_wrong_hostname')).code, 1);
      assert.ok(wrongHostConnections > 0, 'expected a TLS connection attempt');
      assert.equal((await client.db('bootstrap_wrong_hostname').listCollections().toArray()).length, 0);
    } finally { await new Promise((resolve) => proxy.close(resolve)); }
    const dbPassword = randomBytes(24).toString('hex');
    await client.db('admin').command({ createUser: 'bootstrap_connection', pwd: dbPassword, roles: [{ role: 'root', db: 'admin' }] });
    const credentialUri = uri.replace('mongodb://', `mongodb://bootstrap_connection:${dbPassword}@`) + '&authSource=admin';
    const adminPassword = randomBytes(24).toString('hex');
    const credentialResult = await run(credentialUri, 'bootstrap_authenticated', 'root', [dbPassword, adminPassword], adminPassword);
    assert.equal(credentialResult.code, 0, credentialResult.output);
    const credentialUser = await client.db('bootstrap_authenticated').collection('adapter_auth_users').findOne({ _id: 'root' });
    assert.deepEqual(credentialUser.password_hash, scryptSync(adminPassword, credentialUser.password_salt, 64));
    const result = await run(uri, db.databaseName);
    assert.equal(result.code, 0, result.output);
    assert.ok(!result.output.includes('fixture password'));
    const user = await db.collection('adapter_auth_users').findOne({ _id: 'root' });
    assert.equal(user.disabled, false);
    assert.deepEqual(user.groups, ['$admins']);
    assert.equal(user.password_salt.length, 16);
    assert.deepEqual(user.password_hash, scryptSync('fixture password', user.password_salt, 64));
    require('ts-node/register');
    const { MongoPrincipalService } = require('../src/mongodb/mongodb-principal.service');
    const { Metadata } = require('@grpc/grpc-js');
    const metadata = new Metadata();
    metadata.set('authorization', `Basic ${Buffer.from('root:fixture password').toString('base64')}`);
    const principal = new MongoPrincipalService(uri, db.databaseName);
    try {
      const authenticated = await principal.authenticate(metadata);
      assert.equal(authenticated.login, 'root');
      assert.deepEqual(authenticated.groups, ['$admins']);
    } finally { await principal.onModuleDestroy(); }
    await assert.rejects(db.collection('adapter_auth_users').insertOne({ _id: 'root' }));
    assert.equal((await run(uri, db.databaseName)).code, 1);
    await db.collection('adapter_auth_users').deleteMany({});
    assert.equal((await run(uri, db.databaseName)).code, 1);
    const raceDb = client.db('bootstrap_race');
    const race = await Promise.all(Array.from({ length: 8 }, (_, i) => run(uri, raceDb.databaseName, `admin${i}`)));
    assert.equal(race.filter((r) => r.code === 0).length, 1, JSON.stringify(race));
    assert.equal(await raceDb.collection('adapter_auth_users').countDocuments(), 1);
    assert.equal(await raceDb.collection('adapter_auth_bootstrap').countDocuments(), 1);
    await assert.rejects(raceDb.collection('adapter_auth_bootstrap').insertOne({ _id: 'second' }));
    const dirty = client.db('bootstrap_dirty');
    await dirty.collection('adapter_auth_users').insertOne({ _id: 'untrusted' });
    assert.equal((await run(uri, dirty.databaseName)).code, 1);
    assert.equal(await dirty.collection('adapter_auth_users').countDocuments(), 1);
    assert.equal((await dirty.listCollections({ name: 'adapter_auth_bootstrap' }).toArray()).length, 0);
    const corrupt = client.db('bootstrap_corrupt');
    await corrupt.collection('adapter_auth_bootstrap').insertOne({ _id: 'unexpected' });
    assert.equal((await run(uri, corrupt.databaseName)).code, 1);
    assert.equal((await corrupt.listCollections({ name: 'adapter_auth_users' }).toArray()).length, 0);
    const abortDb = client.db('bootstrap_abort');
    await client.db('admin').command({ configureFailPoint: 'failCommand', mode: { skip: 1 }, data: { failCommands: ['insert'], errorCode: 2 } });
    try {
      assert.equal((await run(uri, abortDb.databaseName)).code, 1);
    } finally { await client.db('admin').command({ configureFailPoint: 'failCommand', mode: 'off' }); }
    assert.equal((await abortDb.listCollections().toArray()).length, 0);
    assert.equal((await run(uri, abortDb.databaseName)).code, 0);
    const unknownDb = client.db('bootstrap_unknown');
    await client.db('admin').command({ configureFailPoint: 'failCommand', mode: { times: 2 }, data: { failCommands: ['commitTransaction'], errorCode: 91, errorLabels: ['UnknownTransactionCommitResult', 'RetryableWriteError'] } });
    try {
      const unknown = await run(uri, unknownDb.databaseName);
      assert.equal(unknown.code, 1);
      assert.match(unknown.output, /outcome may be unknown/);
      assert.ok(!unknown.output.includes('fixture password'));
    } finally { await client.db('admin').command({ configureFailPoint: 'failCommand', mode: 'off' }); }
  } finally {
    try { await client?.close(); } finally { await fixture.close(); }
  }
});
