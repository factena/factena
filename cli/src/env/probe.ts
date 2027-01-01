import {
  KurrentDBClient,
  StreamNotFoundError,
} from '@kurrent/kurrentdb-client';
import { randomUUID } from 'node:crypto';

async function probe(url: string) {
  const client = KurrentDBClient.connectionString(url);

  try {
    const events = client.readStream(`factena-health-${randomUUID()}`, {
      maxCount: 1,
    });

    for await (const event of events) {
      if (event.event) {
        break;
      }
    }
  } catch (error) {
    if (!(error instanceof StreamNotFoundError)) {
      throw error;
    }
  } finally {
    await client.dispose();
  }
}

void probe(process.argv[2]).catch((error: unknown) => {
  console.error(error instanceof Error ? error.name : 'Probe failed');
  process.exitCode = 1;
});
