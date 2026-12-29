import { Binary, ClientSession, Db, Document } from 'mongodb';
import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { AppendReq, AppendResp } from '../interfaces/streams';
import { StreamDeletedServiceError } from '../event-store/event-store.errors';
import { getEventId } from '../postgres/postgres-value';
import { parseMetadataPolicyUpdate } from '../postgres/postgres-retention';
import {
  canRecognizeInitialAppend,
  getAppendMismatch,
} from './mongodb-append-expectation';
import { safeInteger, toBuffer, toNumber } from './mongodb-values';

const RETRY_INDEX = { streamName: 1, generation: 1, revision: 1 } as const;

export async function appendInTransaction(
  session: ClientSession,
  db: Db,
  options: NonNullable<AppendReq['options']>,
  streamName: string,
  events: NonNullable<AppendReq['proposedMessage']>[],
  policyUpdate: ReturnType<typeof parseMetadataPolicyUpdate>,
  secured = false,
): Promise<AppendResp> {
  // One transactional counter serializes writers before inspecting stream state.
  const counter = await db
    .collection('counters')
    .findOneAndUpdate(
      { _id: 'global' } as Document,
      { $inc: { value: events.length || 1 } },
      { upsert: true, returnDocument: 'after', session },
    );

  // Validate before every return: replays and mismatches also reserve a fence.
  const lastPosition = safeInteger(counter!.value);

  // The counter changes even for a mismatch, replay, or empty append.
  if (secured) {
    await writeAuthorizationFences(db, session, streamName);
  }

  const state = await db
    .collection('streams')
    .findOne({ _id: streamName } as Document, { session });

  if (state?.tombstoned) {
    throw new StreamDeletedServiceError(streamName);
  }

  const current =
    state?.revision === undefined || state.deleted
      ? null
      : safeInteger(state.revision);
  const expected =
    options.revision === undefined ? undefined : toNumber(options.revision);

  if (canRecognizeInitialAppend(options, state, current, events.length)) {
    const replay = await recognizeInitialAppend(
      session,
      db,
      streamName,
      events,
    );

    if (replay) {
      return replay;
    }
  }

  const mismatch = getAppendMismatch(options, current, expected);

  if (mismatch) {
    if (
      canRecognizeNumericAppend(
        streamName,
        current,
        expected,
        events.length,
        state,
      )
    ) {
      const replay = await recognizeNumericAppend(
        session,
        db,
        streamName,
        expected,
        events,
      );

      if (replay) {
        return replay;
      }
    }

    return mismatch;
  }

  if (!events.length) {
    return emptyAppendSuccess(current);
  }

  // This test-only primitive does not authorize writes or fence all inputs.
  if (testWriteFenceEnabled()) {
    await writeAuthorizationFences(db, session, streamName);
  }

  const revision =
    state?.revision === undefined ? -1 : safeInteger(state.revision);

  await db.collection('stream_events').insertMany(
    events.map((event, i) => ({
      streamName,
      generation: 0,
      revision: safeInteger(revision + i + 1),
      eventId: getEventId(event.id),
      position: lastPosition - events.length + i + 1,
      ...(state == null || state.retryProvenance === 1
        ? { retryProvenance: 1 }
        : {}),
      createdAt: new Date(),
      metadata: event.metadata ?? {},
      customMetadata: Buffer.from(event.customMetadata ?? []),
      data: Buffer.from(event.data ?? []),
    })),
    { session },
  );

  if (policyUpdate) {
    await db
      .collection('retention')
      .updateOne(
        { _id: policyUpdate.streamName } as Document,
        { $set: policyUpdate.policy },
        { upsert: true, session },
      );
  }

  const lastRevision = safeInteger(revision + events.length);

  await db.collection('streams').updateOne(
    { _id: streamName } as Document,
    {
      $set: { revision: lastRevision, deleted: false },
      $setOnInsert: { retryProvenance: 1 },
    },
    { upsert: true, session },
  );

  return {
    success: {
      currentRevision: lastRevision,
      position: {
        commitPosition: lastPosition,
        preparePosition: lastPosition,
      },
    },
  };
}

function testWriteFenceEnabled(): boolean {
  return (
    process.env.NODE_ENV === 'test' &&
    process.env.MONGODB_TEST_WRITE_FENCE === 'true'
  );
}

function emptyAppendSuccess(current: number | null): AppendResp {
  return {
    success: {
      currentRevision: current ?? undefined,
      noStream: current === null ? {} : undefined,
      noPosition: {},
    },
  };
}

async function writeAuthorizationFences(
  db: Db,
  session: ClientSession,
  streamName: string,
): Promise<void> {
  await db
    .collection('authorization_global_fence')
    .updateOne(
      { _id: 'security' } as Document,
      { $set: { token: randomUUID() } },
      { upsert: true, session },
    );
  const canonical = streamName.startsWith('$$')
    ? streamName.slice(2)
    : streamName;

  await db
    .collection('authorization_fences')
    .updateOne(
      { _id: canonical } as Document,
      { $set: { token: randomUUID() } },
      { upsert: true, session },
    );
}

function canRecognizeNumericAppend(
  streamName: string,
  current: number | null,
  expected: number | undefined,
  length: number,
  state: Document | null,
): expected is number {
  return (
    !streamName.startsWith('$') &&
    current !== null &&
    expected !== undefined &&
    expected >= 0 &&
    expected < current &&
    length > 0 &&
    Number.isSafeInteger(expected + length) &&
    expected + length <= current &&
    Number.isSafeInteger(current + 1) &&
    state?.retryProvenance === 1 &&
    (state?.visibleFrom ?? 0) === 0 &&
    !state?.deleted &&
    (state?.generation ?? 0) === 0
  );
}

async function recognizeNumericAppend(
  session: ClientSession,
  db: Db,
  streamName: string,
  expected: number,
  events: NonNullable<AppendReq['proposedMessage']>[],
): Promise<AppendResp | undefined> {
  // Refuse lifecycle and retention ambiguity, including historical metadata.
  const metadata = await db
    .collection('streams')
    .findOne({ _id: `$$${streamName}` } as Document, { session });
  const policy = await db
    .collection('retention')
    .findOne({ _id: streamName } as Document, { session });

  if (metadata || policy) {
    return undefined;
  }

  const collection = db.collection('stream_events');
  const rows = await collection
    .find(
      {
        streamName,
        generation: 0,
        revision: { $gt: expected, $lte: expected + events.length },
      },
      {
        session,
        projection: {
          _id: 0,
          revision: 1,
          eventId: 1,
          position: 1,
          retryProvenance: 1,
        },
        hint: RETRY_INDEX,
      },
    )
    .sort({ revision: 1 })
    .toArray();

  if (
    rows.length !== events.length ||
    !rows.every(
      (row, i) =>
        Number.isSafeInteger(Number(row.revision)) &&
        Number(row.revision) === expected + i + 1 &&
        row.eventId === getEventId(events[i].id) &&
        row.retryProvenance === 1 &&
        row.position != null &&
        Number.isSafeInteger(Number(row.position)) &&
        Number(row.position) >= 0,
    )
  ) {
    return undefined;
  }

  const position = Number(rows[rows.length - 1].position);

  return {
    success: {
      currentRevision: expected + events.length,
      position: {
        commitPosition: position,
        preparePosition: position,
      },
    },
  };
}

async function recognizeInitialAppend(
  session: ClientSession,
  db: Db,
  streamName: string,
  events: NonNullable<AppendReq['proposedMessage']>[],
): Promise<AppendResp | undefined> {
  const stored = await db
    .collection('stream_events')
    .find({ streamName, generation: 0 }, { session })
    .sort({ revision: 1 })
    .toArray();

  if (
    stored.length === events.length &&
    stored.every(
      (row, index) =>
        safeInteger(row.revision) === index &&
        row.eventId === getEventId(events[index].id) &&
        isDeepStrictEqual(row.metadata, events[index].metadata ?? {}) &&
        toBuffer(row.data as Binary | Buffer).equals(
          Buffer.from(events[index].data ?? []),
        ) &&
        toBuffer(row.customMetadata as Binary | Buffer).equals(
          Buffer.from(events[index].customMetadata ?? []),
        ),
    )
  ) {
    const position = safeInteger(stored[stored.length - 1].position);

    return {
      success: {
        currentRevision: 0,
        position: {
          commitPosition: position,
          preparePosition: position,
        },
      },
    };
  }
}
