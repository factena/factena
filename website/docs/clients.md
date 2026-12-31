---
title: Clients and APIs
---

# Clients and APIs

## KurrentDB gRPC

The current interface supports a subset of the KurrentDB/EventStore Streams gRPC API. The project tests against the official Node.js client, `@kurrent/kurrentdb-client`.

```ts
import { KurrentDBClient } from '@kurrent/kurrentdb-client';

const client =
  KurrentDBClient.connectionString`kurrentdb://127.0.0.1:2113?tls=false`;
```

This example uses plaintext for a trusted local environment. See [Security](security.md) before exposing the listener, and [gRPC compatibility and retention](compatibility.md) for supported behavior and limitations.

## HTTP API

A separate HTTP-based client interface is planned alongside gRPC. It is not implemented, and its endpoints and semantics have not been defined. The existing HTTP health and compatibility endpoints do not provide this planned event API.
