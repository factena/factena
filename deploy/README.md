# Kubernetes test environments

Check `kubectl config current-context` and `kubectl get nodes` first. Use a trusted
test cluster with a default StorageClass, kubectl and Helm 3. Use Node.js
`>=26.15.1 <27`.
Run commands from the repository root. Set `HELM` if Helm is outside PATH.

## Images

For a standalone adapter build the first image. The lab uses the same factena
image for workload and chaos Jobs. Run the controlling CLI on the host with
Helm, kubectl and a kubeconfig. The Job image needs no cluster credentials.
Run the import on the Docker host managing k3d. Use your actual cluster name.

```sh
docker build -t factena:local .
docker build -f cli/Dockerfile -t factena-cli:local .
docker run --rm factena-cli:local lab list
k3d image import -c k3s-default factena:local factena-cli:local
```

Alternatively use registry images with unique tags. Set `LAB_ADAPTER_IMAGE` and
`LAB_WORKER_IMAGE` for factena or set `images.adapter` and `images.worker` in Helm.
The development scenario uses only public images.

## GitHub Actions

The lab job creates a disposable kind cluster on the runner, builds both images
from the checkout and loads them into that cluster. It needs no development
cluster credentials. All five smoke workers must reach the start barrier
together. They request 500m CPU and 1920Mi memory in total, in addition to
the database, adapter, proxy and Kubernetes components. Each worker can use
up to one CPU. On failure, check the `lab-results` artifact for scheduling
events, node capacity, pod details and worker logs.

## Development and standalone deployments

```sh
npm ci
npm run dev
```

This starts PostgreSQL, MongoDB and KurrentDB in Kubernetes, forwards 5432,
27017 and 2114 and starts Nest locally. Use `replicaSet=rs0&directConnection=true`
when accessing MongoDB over the local port forward.

The legacy `npm run dev` workflow uses `adapter-dev`; stop it with `npm run stop -- dev`.

### Environment quickstart

From a fresh checkout use Node 26.15.1 or later in the 26.x line. Run `npm ci` and `npm --prefix cli ci`. The latter builds the project CLI. Substitute `node cli/dist/index.js` for `factena` below, or use `npm run --silent factena --` to rebuild it before a command. No global installation is needed.

```sh
# Local: set POSTGRES_URL for a dedicated existing development database first.
factena env up postgres --runtime local --name app-pg
# Compose: managed database with a separate volume. No kubectl needed.
factena env up mongodb --runtime compose --name dev-mongo
# k3d: check the context and explicitly enable the shared loopback ingress once.
factena env setup
factena env setup --apply
npm start
npm run start:mongodb
npm run status
npm run stop -- mongodb
npm run stop
```

Use a different name for each environment. Use `--runtime` to avoid discovery on other runtimes or disambiguate duplicate names. `factena env url NAME` probes the endpoint before printing it. Resolve the URL again after an update or restart.

```sh
factena env list --json
factena env status dev-mongo --json
factena test --env dev-mongo --json
factena test read --env dev-mongo --json
factena trace --env dev-mongo --proxy-port 2213
```

For automation, `env list --json` outputs an array, other `env` actions one object. Progress and unavailable-provider notices go to stderr. Check the exit code: failed environment commands return a JSON error, not a default endpoint. Use `npm run --silent status -- --json` to keep npm banners out of stdout. Bare `test --env` checks connectivity; run `test read`, `test append` and `test subscribe` only on disposable data because they write events. Trace is a foreground diagnostic proxy, not part of environment startup. With `--json` it emits newline-delimited objects. Its local listener speaks plaintext; the upstream connection to Traefik verifies the development CA and hostname.

#### Recovery

- If startup fails, inspect `factena env status NAME` and `factena env logs NAME` and retain the failing phase from stderr. For a failed first start with no saved environment, repeat the original `up` command and options after correcting the cause.
- Local: correct the database URL, permissions or replica set, then run `up` again. Never stop an unknown PID manually on the basis of a stale file.
- Compose: check the local daemon and image availability. After `stop`, use `restart`; after `down`, use `up` to reconnect to the retained volume. Kubernetes: check the intended context, `env setup`, image import and readiness events. `down` removes only runtime resources. Do not use `destroy` as a repair step.

### Managed standalone environments (k3d)

Install the CLI dependencies with `npm --prefix cli ci`. Use Node 26.15.1 or later in the 26.x line, Docker, k3d, kubectl, Helm 3 and OpenSSL. Select the local `k3d-k3s-default` context (or explicitly set `KCLI_CONTEXT` to the active k3d context). Use `HELM` for a non-PATH Helm binary.

```sh
node cli/dist/index.js env setup          # inspect only
node cli/dist/index.js env setup --apply  # explicit loopback access and local CA
npm start                                 # PostgreSQL
npm run start:mongodb
npm run status
node cli/dist/index.js env url mongodb
node cli/dist/index.js env logs mongodb
node cli/dist/index.js env stop mongodb   # pause
node cli/dist/index.js env restart mongodb
npm run stop -- mongodb                   # down, keep data
npm run stop                              # down postgres, keep data
```

`env up postgres --name example` uses a dedicated namespace `kcli-env-example` and builds from the checkout, including uncommitted adapter changes. `env up example` updates it. Use the printed connection string including `tlsCaFile` on this host. TLS protects transport; this development adapter is not for untrusted networks. Only use a trusted development cluster. Do not mix other workloads into managed namespaces.

`env down example` removes the Helm release, route and leaf secret, retaining its PVC. `env destroy example` asks for the namespace name interactively before deleting the retained data. The namespace remains reserved. The shared ingress access stays available to other environments. After a hard crash inspect the Helm release and `kcli-operation` ConfigMap in the affected namespace. Never remove an operation lock while a command may still be running.

### Managed Docker Compose environments

Use a local Docker Engine (28+), the Compose plugin and the repo-local CLI. No Kubernetes setup, Helm, DNS configuration or development CA is required. From the repository root:

```sh
npm --prefix cli ci
npm run --silent factena -- env up postgres --runtime compose --name dev-pg
npm run --silent factena -- env up mongodb --runtime compose --name dev-mongo
npm run --silent factena -- env list --runtime compose
npm run --silent factena -- env url dev-pg
npm run --silent factena -- env logs dev-mongo
npm run --silent factena -- env stop dev-pg
npm run --silent factena -- env restart dev-pg
npm run --silent factena -- env down dev-mongo
npm run --silent factena -- env up dev-mongo
```

Each project has its own network and database volume. The adapter alone is published on `127.0.0.1` with an automatically assigned port, without TLS. This is for trusted development machines only. Retrieve the URL again after each start. The PostgreSQL password is generated in a dedicated credentials volume; keep it together with the database volume. MongoDB runs as an isolated, single-member replica set.

`up` rebuilds from the checkout; `restart` reuses an existing container image. `down` removes containers and network but keeps data. `destroy` also removes the listed volumes after interactive confirmation. Existing projects are discovered from Docker labels even after `down`. Use different names across runtimes. If both runtimes own a name, pass `--runtime compose` or `--runtime kubernetes` explicitly. A new environment defaults to Kubernetes. `--runtime compose` skips Kubernetes discovery entirely.

For an opt-in SDK check on a disposable project run `KCLI_SMOKE_RUNTIME=compose node cli/test/env-smoke.mjs dev-pg`. Repeat with the printed event ID as the last argument to verify persistence after `down` and `up`.

### Standalone Node adapter with an external database

Install the root and CLI dependencies (`npm ci`, `npm --prefix cli ci`). Provide a dedicated development database. The adapter initializes schema, collections and indexes at startup. Do not point it at unrelated or production data. Supply the connection in an environment variable or in the ignored repository-root `.env` (restrict permissions to the owner). Never pass credentials as CLI arguments.

- PostgreSQL: `POSTGRES_URL` or `DATABASE_URL`, including database name.
- MongoDB: `MONGODB_URI` or `DATABASE_URL`, including the replica set (`?replicaSet=rs0`) and a database path or `MONGODB_DATABASE`. Use `directConnection=true` for a single externally mapped member where appropriate. SRV discovery is also accepted.

```sh
npm run --silent factena -- env up postgres --runtime local --name app-pg
npm run --silent factena -- env up mongodb --runtime local --name app-mongo
npm run --silent factena -- env list --runtime local
npm run --silent factena -- env url app-pg --runtime local
npm run --silent factena -- env down app-pg --runtime local
```

Explicit `--runtime local` skips Docker and cluster discovery. The adapter binds to dynamic loopback ports; use `env url` again after restart. `up` compiles from source, `restart` reuses the saved build. Both reread database configuration, which is not stored in the environment record. `logs` reports lifecycle history rather than raw database diagnostics. `destroy` is for forgetting a local adapter only, never for removing an external database.

### Monitoring and lab on k3d

```sh
factena env up postgres --name demo --monitoring
factena env up demo --lab --json
factena lab run smoke --env demo --json  # explicit 30-second write workload
factena env restart demo                 # still idle, no automatic rerun
factena env up demo                      # back to adapter and database only
factena env down demo
```

`--monitoring` provides Prometheus and a Grafana viewer under `/prometheus/` and `/grafana/` on the same TLS host. `--lab` also builds and imports the current CLI worker image, starts two idle workers and an internal Toxiproxy with no faults. Both flags are Kubernetes-only and mutually exclusive. `restart` retains the selection; `up` without either flag removes it. No generator or fault injection starts automatically. The opt-in smoke command runs one bounded mixed worker against this environment via Toxiproxy. Use only disposable test data. Other `lab run` scenarios retain their isolated run namespaces, not the named adapter's database. Monitoring and worker artifacts are ephemeral. Use the `caFile` from JSON output to trust the local issuer for HTTPS requests; no global certificate store is modified.

To repeat the SDK and TLS proxy acceptance checks against an isolated, running k3d environment, set `KCLI_TEST_K3D_ENV=demo` for `npm --prefix cli test`. This creates test streams. The comparison command accepts `--env` for the adapter only; supply the reference with `KDB_COMPARE_CONNECTION`.

### Manual Helm deployments

Use one release per namespace because service names are fixed. Helm examples
for independent environments follow.

```sh
helm upgrade --install adapter deploy -n pg --create-namespace --set adapter.replicas=3 --wait
helm upgrade --install adapter deploy -n mongo --create-namespace -f deploy/scenarios/mongodb.yaml --wait
helm upgrade --install adapter deploy -n dev --create-namespace -f deploy/scenarios/dev.yaml --wait
helm upgrade --install adapter deploy -n lab --create-namespace -f deploy/scenarios/soak.yaml -f deploy/scenarios/monitoring.yaml --wait
```

The last command installs idle infrastructure. Use [factena lab](../doc/soak-testing.md)
for actual workloads. It creates a separate namespace per run, installs the
same chart, then renders and submits the Job manifests once services are ready.
The caller needs namespace create/get/list/label/delete and permissions for the
chart resources, ConfigMaps, Secrets, Jobs, Pods and logs. Workers receive no
service account credentials.

```sh
npm ci --prefix cli
node cli/dist/index.js lab run smoke --output lab-results --cleanup
node cli/dist/index.js lab run mixed --backend postgres --replicas 3 --monitoring
```

### Three-member MongoDB lab (experimental)

`mongodb-cluster-8h` opts into three MongoDB data-bearing members; other
scenarios retain the single-member default. The plan is idle until explicitly
run with `node cli/dist/index.js lab run mongodb-cluster-8h`. It uses the
normal per-run namespace and six existing workload clients. Inspect the plan,
available host resources and disk capacity before authorizing a long run.
Each claim in this scenario requests `LAB_VOLUME_SIZE` (default 10Gi): three
members plus artifacts, Prometheus and Grafana. A PVC request is not necessarily
an enforced disk quota; monitor actual host free space. The burst worker targets
one stream with 100,000 synthetic events, 240 per approximately 1 MiB JSON
append (the final append is smaller), with no delay between burst batches.
Each event has a nominal 4096-byte payload setting; the precise encoded size
is recorded per attempt in the ledger. Post-burst traffic is mostly reads.
A complete burst and full deterministic readback are required for PASS; the
final burst stream read has a five-minute deadline. Prometheus and Grafana are
enabled. This scenario does not schedule an election or inject faults.

Use a unique new namespace and release for manual Helm tests:
set `backend=mongodb` and `mongodb.topology=replicaSet`. Never upgrade an
existing single-member release in place: this is not a data migration.

Members have stable StatefulSet DNS names and separate retained PVCs. Bootstrap
is attempted only by member 0 for an uninitialized set; it never reconfigures
an existing set. The adapter seeds all three members and requests majority,
journaled writes. StatefulSet claims are retained on scale-down or Helm
uninstall, but namespace deletion still deletes them. Existing single-member
data is not mounted or copied. Port-forwarding a single member does not make
the advertised cluster DNS reachable from the host.

This is an unauthenticated, unencrypted test setup, restricted to a trusted
cluster and subject to the NetworkPolicy/CNI caveat below. All members share
one host in single-node k3d: it is not host-level HA or a production durability
test. Render validation is not proof of election, failover, recovery or an 8h
soak; verify those separately before relying on the topology.

## Storage and access

The chart uses ClusterIP services and a NetworkPolicy allowing pod ingress from
the same release. Use a CNI enforcing NetworkPolicy. Egress is unrestricted.
Grafana allows anonymous viewing. MongoDB, the reference node, Toxiproxy and
the adapter are unauthenticated. PostgreSQL uses a public test password.
Keep deployments private.

Each claim requests `storage.size` (factena variable `LAB_VOLUME_SIZE`, default 2Gi).
The artifact volume must be shared between workers. With multiple nodes use a
shared filesystem and `LAB_ARTIFACTS_ACCESS_MODE=ReadWriteMany`, or ensure
workers share a node. Allow sufficient space for database and journal growth.

For standalone Helm releases `helm uninstall` retains claims. Reuse the same
namespace and release name to reattach them. Deleting a namespace also deletes
the claims. Export artifacts before using `lab clean` or `--cleanup`.
