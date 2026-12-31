---
sidebar_position: 4
title: gRPC compatibility and retention
---

# gRPC compatibility and retention

The adapter supports a subset of the Streams API through the official KurrentDB client. Filtering is supported for `$all` reads and subscriptions, but not for named streams. Backwards subscriptions are not supported.

Retention metadata (`$maxCount`, `$maxAge` and `$tb`) hides events from stream reads before scavenging. Hidden events can remain in storage and in `$all` until a scavenge runs. Truncation metadata alone does not scavenge a stream to absolute emptiness: the last event is retained.

PostgreSQL global positions use a sequence rather than full KurrentDB position semantics. The adapter serializes inserts through commit, subject to the deployment and writer prerequisites in the repository's PostgreSQL global-position ordering guide.

MongoDB retry recognition has limitations and is not an exactly-once guarantee. Read the MongoDB retry compatibility and deployment prerequisites in the repository before relying on it.
