---
title: Security
---

# Security

The public listener does not authenticate or authorize clients. Anyone who can reach it can use adapter operations, including destructive operations. Bind it to loopback or a private interface, restrict access to trusted workloads, and use an authenticated gateway where access control is required. Protect the internal listener from untrusted local processes as well.

## TLS

Configure both `GRPC_TLS_CERT_FILE` and `GRPC_TLS_KEY_FILE` to enable TLS on the public listener. Use a PEM certificate chain and its matching unencrypted private key. TLS protects transport and lets clients verify the server; it does not authenticate clients. When both variables are absent, the public listener uses plaintext.

The proxy-to-internal-server connection remains plaintext on loopback. With TLS enabled, `INTERNAL_GRPC_URL` must use `127.0.0.1`, `::1` or `localhost`. Protect database connections and credentials separately. See the repository README and public security preflight for further deployment restrictions.
