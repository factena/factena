import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
export const root = fileURLToPath(new URL('../../../', import.meta.url));

export function redact(text: string) {
  return text
    .replace(/\b[\w+.-]+:\/\/[^\s]+/g, '[url]')
    .replace(
      /((?:password|secret|token|authorization)\s*[:=]\s*).*/gi,
      '$1[redacted]',
    );
}

export function run(
  bin: string,
  args: string[],
  timeout = 20000,
  input?: string,
): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = spawn(bin, args, { cwd: root, stdio: 'pipe', shell: false });
    let out = '',
      err = '',
      reason = '';

    const terminate = (message: string) => {
      reason = message;
      child.kill('SIGKILL');
    };

    const timer = setTimeout(() => terminate('timed out'), timeout);
    const interrupt = () => terminate('interrupted');

    process.once('SIGINT', interrupt);
    process.once('SIGTERM', interrupt);
    child.stdin.on('error', () => {
      /* report child exit below */
    });
    child.stdin.end(input);
    child.stdout.setEncoding('utf8').on('data', (data: string) => {
      out += data;

      if (out.length > 8_000_000) {
        terminate('output too large');
      }
    });
    child.stderr.setEncoding('utf8').on('data', (data: string) => {
      err = (err + data).slice(-4096);
    });
    child.on('error', (error) => {
      reason = error.message;
    });
    child.on('close', (code) => {
      clearTimeout(timer);
      process.off('SIGINT', interrupt);
      process.off('SIGTERM', interrupt);

      if (code === 0 && !reason) {
        resolve(out.trim());
      } else {
        reject(
          new Error(
            `${bin}: ${reason || `exit ${code}`} ${input ? '' : redact(err).slice(-800)}`.trim(),
          ),
        );
      }
    });
  });
}
