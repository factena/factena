---
sidebar_position: 4
title: gRPC compatibility and retention
---

# gRPC compatibility and retention

Factena supports a subset of the Streams API through the official KurrentDB client. Filtering is supported for `$all` reads and subscriptions, but not for named streams. Backwards subscriptions are not supported.

## Discovering available methods

Use `ServerFeatures.GetSupportedMethods` before calling optional RPCs. In the default configuration both backends advertise the five Streams methods, discovery itself, `Gossip.Read` and `Monitoring.Stats`. Gossip describes a single endpoint, not a replicated cluster.

Regular stream subscriptions work without persistent subscription groups. Neither backend implements persistent groups or the administrative operations `Shutdown`, `MergeIndexes`, `ResignNode`, `SetNodePriority` and `RestartPersistentSubscriptions`. These methods are absent from discovery and return gRPC `UNIMPLEMENTED` when called directly. The SDK may fall back to `GET /subscriptions`, which returns HTTP 501 rather than an empty list.

## Retention and scavenging

PostgreSQL advertises `StartScavenge` and `StopScavenge`. MongoDB disables both by default. Its unsafe opt-in is not a production recommendation. Send cancellation to the instance running the job. A missing or completed job returns `NOT_FOUND`; a batch already in progress may finish after cancellation.

Retention metadata (`$maxCount`, `$maxAge` and `$tb`) hides events from stream reads before scavenging. Hidden events can remain in storage and in `$all` until a scavenge runs. Truncation metadata alone does not scavenge a stream to absolute emptiness: the last event is retained.

PostgreSQL global positions use a sequence rather than full KurrentDB position semantics. Factena serializes inserts through commit, subject to the deployment and writer prerequisites in the repository's PostgreSQL global-position ordering guide.

## Retry recognition

For eligible retries, Factena uses the KurrentDB convention of matching event IDs in order at the stream revisions immediately following the expected revision. A match acknowledges the existing events without rewriting them. The returned revision and position refer to the last matched event, not necessarily the current end of the stream.

Support currently differs by backend:

- **MongoDB** can recognize retries with an exact numeric expected revision by ID alone. It does not compare the event type, data or metadata on this path. Initial writes with `NO_STREAM` use a separate, stricter check that also compares content. Retention settings or stream recreation can prevent recognition.
- **PostgreSQL** can return `WrongExpectedVersion` for an identical retry even when the original append succeeded.

Event IDs do not guarantee exactly-once delivery. Do not rely on deduplication with `ANY`. See [Event IDs and retries](clients.md#event-ids-and-retries) for client responsibilities and recovery after a lost reply.
