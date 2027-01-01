import { AsyncLocalStorage } from 'node:async_hooks';
import { redact } from './process.js';
export type Addons = 'none' | 'monitoring' | 'lab';
export interface Result {
  name?: string;
  backend?: string;
  runtime?: 'kubernetes' | 'compose' | 'local';
  context?: string;
  state?: string;
  url?: string;
  image?: string;
  imageId?: string;
  pid?: number;
  logs?: string;
  addons?: Addons;
  grafana?: string;
  prometheus?: string;
  usage?: string;
  caFile?: string;
}
// Keep programmatic resolution isolated from concurrent CLI invocations.
const channel = new AsyncLocalStorage<Result[]>();

export function emit(result: Result, text?: string) {
  const collector = channel.getStore();

  if (collector) {
    collector.push(result);

    return;
  }

  console.log(
    text ??
      result.logs ??
      [
        result.name,
        result.backend,
        result.context ?? result.runtime,
        result.state,
      ].join('\t'),
  );
}

export function heading() {
  if (!channel.getStore()) {
    console.log('NAME\tBACKEND\tCONTEXT\tSTATUS');
  }
}

export async function collect(task: () => Promise<void>) {
  const records: Result[] = [];

  await channel.run(records, task);

  return records;
}

export async function jsonOutput(action: string, task: () => Promise<void>) {
  try {
    const records = await collect(task);

    console.log(
      JSON.stringify(
        action === 'list' ? records : (records[0] ?? { action, ok: true }),
      ),
    );
  } catch (error) {
    console.log(
      JSON.stringify({
        error: redact(error instanceof Error ? error.message : String(error)),
      }),
    );
    process.exitCode = 1;
  }
}
