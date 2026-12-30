// Preflight subprocess safety net: a regression must not bind an unguarded server.
// This is loaded only by the test subprocess, never by the deployed entrypoint.
// oxlint-disable-next-line typescript/no-require-imports
const net = require('node:net');

net.Server.prototype.listen = function () {
  throw new Error('test preflight bind guard blocked a listener');
};
