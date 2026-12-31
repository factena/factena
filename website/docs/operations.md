---
title: Operations
---

# Operations

## Deployment and shutdown

The repository's deployment guide describes Kubernetes prerequisites, image preparation and Helm deployments. `npm start` deploys the standalone PostgreSQL adapter to Kubernetes; `npm run stop` stops its workloads while retaining data. The development environment uses `npm run dev` and can be stopped with `npm run stop -- dev`.

On shutdown, the proxy stops accepting connections and gives existing connections a ten-second grace period before closing remaining sockets. An interrupted or unacknowledged write can already have committed: reconcile its outcome before retrying. Resume interrupted subscriptions from a safely processed checkpoint.

## Retention and scavenging

Retention settings can hide events from stream reads before scavenging removes them from storage and `$all`. Read [gRPC compatibility and retention](compatibility.md) before operating scavenging. MongoDB scavenging is disabled by default; the experimental backend has additional restrictions in the repository architecture guide.
