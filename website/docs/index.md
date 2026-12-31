---
sidebar_position: 1
title: Introduction
slug: /
---

# Event Store Adapter

Event Store Adapter provides event storage backed by PostgreSQL by default; an experimental MongoDB backend is available as an opt-in.

## Client interfaces

The current interface implements a compatible subset of the KurrentDB/EventStore Streams gRPC API and works with the official `@kurrent/kurrentdb-client`. It is not a complete KurrentDB replacement.

A separate HTTP-based interface is planned alongside gRPC. It is not implemented yet; its API and behavior have not been defined.

## Supported gRPC operations

- Append and BatchAppend
- Stream and `$all` reads and subscriptions
- Stream metadata retention, deletion, tombstoning and scavenging

Start with [Getting started](getting-started.md), then review [Configuration](configuration.md) and [Security](security.md) before deploying. See [Clients and APIs](clients.md) and [gRPC compatibility and retention](compatibility.md) for the supported interface and its limitations.

## Security

The public listener does **not** provide client authentication or authorization. Anyone who can reach it can use its operations, including destructive ones. Restrict access to trusted workloads, protect the internal listener, and use an authenticated gateway where access control is required. TLS protects transport but does not authenticate clients.
