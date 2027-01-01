---
sidebar_position: 5
title: Development and testing
---

# Development and testing

Use the repository CLI, `factena`, for supported testing and tracing workflows. The test laboratory creates isolated Kubernetes workloads and produces reports. Prepare the cluster and images as described in the repository deployment guide before running a scenario.

```bash
npm ci --prefix cli
npm run --silent factena -- lab list
npm run --silent factena -- lab run smoke --timeout 8m --output lab-results --cleanup
```

To check Factena, run `npm run lint`, `npm run lint:security`, `npm run unittest` and `npm test`. End-to-end tests require Docker for Testcontainers. See the repository's contribution guide and laboratory guide for details.

## Work on this site

From the repository root:

```bash
npm ci --prefix website
npm --prefix website start
npm --prefix website run build
```

Documentation source lives in `website/docs`. A push to `master` builds and deploys the site with GitHub Actions once GitHub Pages is configured to use Actions as its source.
