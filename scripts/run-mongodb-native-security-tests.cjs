'use strict';

const { spawnSync } = require('node:child_process');
const os = require('node:os');

const env = { ...process.env };
if (!env.TMPDIR) env.TMPDIR = os.tmpdir();

const result = spawnSync(process.execPath, [
  '--test',
  '--test-concurrency=1',
  '-r',
  'ts-node/register',
  'test/mongodb/mongodb-native-composition.node-test.ts',
  'test/mongodb/mongodb-native-composition.grpc.test.ts',
  'test/mongodb/mongodb-infrastructure-borrowing.node-test.ts',
  'test/mongodb/mongodb-native-users.grpc.test.ts',
  'test/mongodb/mongodb-native-users-bounds.grpc.test.ts',
  'test/mongodb/mongodb-native-users-client-options.grpc.test.ts',
  'test/mongodb/mongodb-native-append-acl-race.grpc.test.ts',
  'test/mongodb/mongodb-native-append-closed-reads.grpc.test.ts',
  'test/mongodb/mongodb-native-batch-authorization.grpc.test.ts',
  'test/mongodb/mongodb-native-delete-auth.grpc.test.ts',
  'test/mongodb/mongodb-native-identity.grpc.test.ts',
  'test/mongodb/mongodb-native-identity-primary.grpc.test.ts',
], { env, stdio: 'inherit' });

if (result.error) throw result.error;
if (result.signal) {
  process.kill(process.pid, result.signal);
} else {
  process.exitCode = result.status;
}
