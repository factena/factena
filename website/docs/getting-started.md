---
sidebar_position: 2
title: Getting started
---

# Getting started

## Start locally with Docker Compose

Use Node.js `>=26.15.1 <27`, Docker Engine 28 or later and the Compose plugin on a trusted development machine. From the repository root, start Factena with PostgreSQL:

```bash
npm ci --prefix cli
npm run --silent factena -- env up postgres --runtime compose --name dev-pg
npm run --silent factena -- env url dev-pg --runtime compose
```

Use the returned URL with your [gRPC client](clients.md). This environment listens on loopback without TLS. Check the URL again after each start because the port can change.

To remove the containers while keeping the database volume and credentials:

```bash
npm run --silent factena -- env down dev-pg --runtime compose
```

## Develop with Kubernetes

The development environment requires Node.js `>=26.15.1 <27`, a trusted Kubernetes cluster with a default StorageClass, `kubectl` and Helm 3. Check the current context and cluster nodes before starting:

```bash
kubectl config current-context
kubectl get nodes
npm ci
npm ci --prefix cli
npm run dev
```

The development command starts PostgreSQL, MongoDB and KurrentDB in Kubernetes and runs Factena locally with hot reload. The development cluster is intended for testing. Stop its workloads with:

```bash
npm run stop -- dev
```

For standalone deployment, `npm start` deploys Factena with PostgreSQL to Kubernetes; it does not start a local-only process. Consult the deployment guide in the repository before deploying images or changing cluster settings.

Next, review the [security requirements](security.md) and connect a [gRPC client](clients.md).
