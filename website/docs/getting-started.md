---
sidebar_position: 2
title: Getting started
---

# Getting started

The development environment requires Node.js `>=26.15.1 <27`, a trusted Kubernetes cluster with a default StorageClass, `kubectl` and Helm 3. Check the current context and cluster nodes before starting:

```bash
kubectl config current-context
kubectl get nodes
npm ci
npm run dev
```

The development command starts PostgreSQL, MongoDB and KurrentDB in Kubernetes and runs the adapter locally with hot reload. The development cluster is intended for testing. Stop its workloads with:

```bash
npm run stop -- dev
```

For standalone deployment, `npm start` deploys the PostgreSQL adapter to Kubernetes; it does not start a local-only process. Consult the deployment guide in the repository before deploying images or changing cluster settings.

Next, review the [security requirements](security.md) and connect a [gRPC client](clients.md).
