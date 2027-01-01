// Preserve npm run stop -- dev for the separate legacy Nest workflow.
const { spawnSync } = require('node:child_process');
const args = process.argv.slice(2);
if (args.length === 1 && args[0] === 'dev') {
  process.argv.splice(2, 0, 'stop');
  require('./run.cjs');
} else if (
  args.length <= 1 &&
  ['postgres', 'mongodb'].includes(args[0] ?? 'postgres')
) {
  const result = spawnSync(
    process.execPath,
    [
      process.env.npm_execpath,
      '--prefix',
      'cli',
      'run',
      'dev',
      '--',
      'env',
      'down',
      args[0] ?? 'postgres',
    ],
    { stdio: 'inherit' },
  );
  process.exitCode = result.status ?? 1;
} else {
  console.error('Expected npm run stop [-- dev|postgres|mongodb]');
  process.exitCode = 1;
}
