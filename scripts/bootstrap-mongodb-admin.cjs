#!/usr/bin/env node
'use strict';
// Offline, experimental provisioning only. Never enable public authentication here.
const { randomBytes, scrypt: scryptCallback, timingSafeEqual } = require('node:crypto');
const { promisify } = require('node:util');
const { constants, promises: fs } = require('node:fs');
const { MongoClient } = require('mongodb');
const scrypt = promisify(scryptCallback);
const usersName = 'adapter_auth_users';
const markerName = 'adapter_auth_bootstrap';

async function readUri(file) {
  if (!constants.O_NOFOLLOW || !process.getuid) throw new Error('unsupported platform');
  // Operator-selected path: open without following the final symlink, then validate the opened descriptor below.
  // oxlint-disable-next-line security/detect-non-literal-fs-filename
  const handle = await fs.open(file, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  const buffer = Buffer.alloc(8193);
  try {
    const stat = await handle.stat();
    if (!stat.isFile() || stat.uid !== process.getuid() || (stat.mode & 0o077) || stat.size > 8192) throw new Error('invalid file');
    let used = 0;
    while (used < buffer.length) {
      const { bytesRead } = await handle.read(buffer, used, buffer.length - used, null);
      if (!bytesRead) break;
      used += bytesRead;
    }
    const uri = buffer.subarray(0, used).toString('utf8');
    if (!used || used > 8192 || !Buffer.from(uri, 'utf8').equals(buffer.subarray(0, used)) || /[\0\r\n]/.test(uri)) throw new Error('invalid file');
    return uri;
  } finally { buffer.fill(0); await handle.close(); }
}

function verifiedClient(uri) {
  // Fragments have no meaning in MongoDB URIs and must not hide query options.
  if (uri.includes('#') || process.env.NODE_TLS_REJECT_UNAUTHORIZED === '0') throw new Error('invalid TLS');
  const query = uri.indexOf('?');
  const seen = new Set();
  if (query !== -1) {
    for (const [name] of new URLSearchParams(uri.slice(query + 1))) {
      let key = name.toLowerCase();
      if (key === 'ssl') key = 'tls';
      // Do not let a URI override the hostname checked against the certificate.
      if (key === 'servername') throw new Error('invalid TLS');
      if (key.startsWith('tls') || key === 'rejectunauthorized' || key === 'checkserveridentity') {
        if (seen.has(key)) throw new Error('ambiguous TLS');
        seen.add(key);
      }
    }
  }
  const client = new MongoClient(uri, { promoteBuffers: true, readPreference: 'primary', serverSelectionTimeoutMS: 10000 });
  if (client.options.tls !== true || client.options.rejectUnauthorized === false || client.options.checkServerIdentity != null) throw new Error('invalid TLS');
  return client;
}

async function main() {
  const [option, uriFile, login, fullName, ...extra] = process.argv.slice(2);
  const database = process.env.MONGODB_DATABASE;
  if (option !== '--uri-file' || !uriFile || Object.hasOwn(process.env, 'MONGODB_URI') || extra.length || !login || login.includes(':') || login.includes('\0') ||
      Buffer.byteLength(login) > 512 || !fullName || fullName.includes('\0') ||
      Buffer.byteLength(fullName) > 1024 || !database || process.stdin.isTTY) {
    throw new Error('invalid input');
  }
  const uri = await readUri(uriFile);
  let length = 0;
  const chunks = [];
  let bytes;
  let hash;
  let client;
  try {
    for await (const chunk of process.stdin) {
      length += chunk.length;
      chunks.push(chunk);
      if (length > 3500) throw new Error('input too large');
    }
    bytes = Buffer.concat(chunks);
    const password = bytes.toString('utf8');
    if (!bytes.length || !Buffer.from(password, 'utf8').equals(bytes) || password.includes('\0') ||
        Buffer.byteLength(login) + 1 + bytes.length > 4096) throw new Error('invalid password');
    const salt = randomBytes(16);
    hash = await scrypt(password, salt, 64);
    client = verifiedClient(uri);
    await client.connect();
    const db = client.db(database);
    // Strict fresh-store requirement avoids trusting pre-existing options, views, indexes or validators.
    const existing = await db.listCollections({}, { nameOnly: true }).toArray();
    if (existing.some(({ name }) => name === usersName || name === markerName)) throw new Error('store exists');
    const session = client.startSession();
    let committing = false;
    try {
      session.startTransaction({ readConcern: { level: 'local' }, writeConcern: { w: 'majority', j: true }, readPreference: 'primary' });
      await db.createCollection(markerName, { session, validator: { _id: { $eq: 'initialized' } }, validationLevel: 'strict', validationAction: 'error' });
      await db.createCollection(usersName, { session });
      const users = db.collection(usersName);
      const markers = db.collection(markerName);
      await markers.insertOne({ _id: 'initialized', login, created_at: new Date() }, { session });
      await users.insertOne({ _id: login, full_name: fullName, disabled: false, groups: ['$admins'], password_salt: salt, password_hash: hash, updated_at: new Date() }, { session });
      const rows = await users.find({}, { session }).limit(2).toArray();
      const marks = await markers.find({}, { session }).limit(2).toArray();
      const user = rows[0];
      if (rows.length !== 1 || marks.length !== 1 || marks[0]._id !== 'initialized' || marks[0].login !== login ||
          user._id !== login || user.full_name !== fullName || user.disabled !== false ||
          !Array.isArray(user.groups) || user.groups.length !== 1 || user.groups[0] !== '$admins' ||
          !(user.updated_at instanceof Date) || !Buffer.isBuffer(user.password_salt) || user.password_salt.length !== 16 ||
          !Buffer.isBuffer(user.password_hash) || user.password_hash.length !== 64) throw new Error('verification failed');
      const check = await scrypt(password, user.password_salt, 64);
      try {
        if (!timingSafeEqual(check, user.password_hash)) throw new Error('verification failed');
      } finally { check.fill(0); }
      committing = true;
      await session.commitTransaction();
      const metadata = await db.listCollections({ name: { $in: [usersName, markerName] } }).toArray();
      const markerInfo = metadata.find((entry) => entry.name === markerName);
      const userInfo = metadata.find((entry) => entry.name === usersName);
      const indexes = await users.listIndexes().toArray();
      if (metadata.length !== 2 || userInfo?.type !== 'collection' || markerInfo?.type !== 'collection' ||
          markerInfo.options?.validator?._id?.$eq !== 'initialized' ||
          markerInfo.options?.validationLevel !== 'strict' || markerInfo.options?.validationAction !== 'error' ||
          indexes.length !== 1 || indexes[0].name !== '_id_' || indexes[0].key?._id !== 1) throw new Error('schema verification failed');
      const persisted = await users.findOne({ _id: login }, { readConcern: { level: 'majority' } });
      const persistedMarker = await markers.findOne({ _id: 'initialized' }, { readConcern: { level: 'majority' } });
      if (!persisted || persisted.full_name !== fullName || persisted.disabled !== false ||
          !Array.isArray(persisted.groups) || persisted.groups.length !== 1 || persisted.groups[0] !== '$admins' ||
          !Buffer.isBuffer(persisted.password_salt) || !persisted.password_salt.equals(salt) ||
          !Buffer.isBuffer(persisted.password_hash) || !persisted.password_hash.equals(hash) ||
          persistedMarker?.login !== login) throw new Error('readback failed');
    } catch (error) {
      if (!committing) await session.abortTransaction().catch(() => {});
      throw error;
    } finally { await session.endSession(); }
  } finally {
    try { await client?.close(); } finally {
      bytes?.fill(0);
      hash?.fill(0);
      for (const chunk of chunks) chunk.fill(0);
    }
  }
  console.log('Experimental MongoDB administrator provisioned.');
}
if (require.main === module) main().catch(() => {
  console.error('Experimental MongoDB bootstrap failed; outcome may be unknown. Do not retry blindly.');
  process.exitCode = 1;
});
module.exports = { verifiedClient };
