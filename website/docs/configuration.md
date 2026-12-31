---
sidebar_position: 3
title: Configuration
---

# Configuration

PostgreSQL is the default backend. Configure it using `POSTGRES_URL`, or the individual `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER` and `POSTGRES_PASSWORD` variables.

The public listener defaults to `0.0.0.0:2113`. The internal gRPC listener defaults to loopback on the public port plus 100 (`127.0.0.1:2213` by default). Set `GRPC_URL` or `INTERNAL_GRPC_URL` to change them. Protect both listeners from untrusted access.

Set both `GRPC_TLS_CERT_FILE` and `GRPC_TLS_KEY_FILE` to enable TLS on the public listener. TLS does not add client authentication or authorization. Restrict access and use an authenticated gateway if needed.

See [Security](security.md) for listener and deployment precautions.

MongoDB is experimental, opt-in and not production-ready. Its deployment prerequisites, unsafe options and restrictions are documented in the repository's architecture guide. Do not treat it as a drop-in production backend.

The repository README describes additional settings, message limits, TLS requirements and operational constraints.
