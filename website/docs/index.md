---
sidebar_position: 1
title: Overview
slug: /
---

# KurrentDB Adapter

KurrentDB Adapter exposes a compatible subset of the KurrentDB/EventStore Streams gRPC API. It uses PostgreSQL by default; an experimental MongoDB backend is available as an opt-in.

The adapter works with the official `@kurrent/kurrentdb-client`. It is a partial adapter, not a complete KurrentDB replacement.

## Supported operations

- Append and BatchAppend
- Stream and `$all` reads and subscriptions
- Stream metadata retention, deletion, tombstoning and scavenging

See [Compatibility](compatibility.md) for important differences and [Getting started](getting-started.md) for the development setup.

## Security

The public listener does **not** provide client authentication or authorization. Anyone who can reach it can use its operations, including destructive ones. Restrict access to trusted workloads, protect the internal listener, and use an authenticated gateway where access control is required. TLS protects transport but does not authenticate clients.
