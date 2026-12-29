# Experimental MongoDB backup and recovery runbook

**Not production-ready.** This is a full, non-sharded replica-set backup and recovery procedure, not an in-place repair. The operator, database owner and application owner must approve its use and the recovery point. The application does not enforce writer isolation or backup consistency.

## Evidence and boundaries

The [disposable test](../test/mongodb/mongodb-backup-restore.md) at commit `2743f67` used same-host, unauthenticated MongoDB 7.0.31 and Database Tools 100.16.0, with three members each in source and target. A live event was acknowledged while the dump was paused; replayed state, indexes and SDK reads/positions were compared. A no-replay control omitted the event, and a negative control detected a deleted event. There was no forced failover. Separately, the config-file commands below succeeded against authenticated, single-member disposable source and target sets using highly privileged root identities; that test did not cover TLS, least-privilege roles, a concurrent write or the adapter. Authenticated three-member recovery, cross-host recovery, host failure, production performance and external checkpoints have not been verified. This is not a general durability or availability guarantee.

The chart defaults to PostgreSQL and a single-member MongoDB topology, not the tested three-member topology; its MongoDB database name is normally `kurrentdb_adapter` (`soak` in the lab). Inspect the actual deployment rather than assuming these defaults.

## Before taking a backup

1. Identify and record the source deployment, replica-set name, all hosts, MongoDB server and FCV, tool versions, selected database names, archive owner, time window and intended restore environment. Confirm it is a non-sharded replica set; this recipe does not cover sharded clusters. Check the [mongodump reference](https://www.mongodb.com/docs/database-tools/mongodump/) for unsupported data types, operations and full-dump restrictions. Verify target server/FCV and tool compatibility against MongoDB's documentation; do not assume arbitrary versions work.
2. Arrange sufficient private disk space and oplog retention for the entire dump. Stop schema migrations, collection renames and user/role changes during the dump; review other documented operations that invalidate it. Do not change FCV during the dump. If an FCV transition occurred during it, quarantine the archive and take a new backup after the transition is complete. If the oplog rolls over or the tool fails, the backup has failed: retain diagnostic evidence securely and start a new backup after fixing the cause. Never publish a partial archive as successful.
3. For an exact cutover baseline, stop and fence **all** writers: every adapter instance including old/incompatible versions, application writers, maintenance jobs and direct MongoDB clients. Drain/reconcile in-flight writes; timeouts and disconnects can mean unknown outcomes, not rollback. Stop consumers and external processes; record their last safely processed checkpoints and pending work separately, because external checkpoints are not in the dump. A live backup is possible in the tested format but its end is not automatically an application cutover boundary.
4. Provision least-privilege backup credentials and a separate restore identity; verify actual privileges and authentication with the DBA. Full dump requires access to all included databases and the oplog. The usual `restore` role alone is insufficient for `--oplogReplay`: MongoDB documents a user-defined role granting `anyAction` on `anyResource`; this is highly privileged and must be narrowly controlled and removed after use. Additional privileges may be needed for `system.profile`. See [restore access and behavior](https://www.mongodb.com/docs/database-tools/mongorestore/mongorestore-behavior-access-usage/). The separate backup and replay roles described here have not been tested.

### Credentials and identity

Create separate source and target Database Tools YAML config files in a private directory, mode `0600`, by an approved secret-delivery method; don't echo secrets, paste them into shell history, enable shell tracing, put them in process arguments, or assume environment variables are secret. MongoDB Tools `--config` supports `uri`, `password`, and `sslPEMKeyPassword`; a command-line counterpart overrides the config. Use a URI without a database selection, with the appropriate replica set, TLS and authentication settings. Do not copy config contents into tickets or logs. Secure and remove temporary credentials under the local secret-handling policy. Config protects arguments, not a compromised host or privileged processes. Refer to the [mongodump](https://www.mongodb.com/docs/database-tools/mongodump/) and [mongorestore](https://www.mongodb.com/docs/database-tools/mongorestore/) options for exact YAML syntax and restrictions.

Independently connect using an approved interactive `mongosh` session to each environment (authenticate without credentials in arguments or history). On **each**, run the following read-only commands and record the results against an independently maintained infrastructure inventory:

```javascript
db.hello()
rs.conf()
rs.status()
db.adminCommand({ getParameter: 1, featureCompatibilityVersion: 1 })
```

Compare hostnames, set membership, primary and FCV with the approved inventory, network and storage identities. A set name alone is not unique. Confirm the target is a **new, empty, isolated** replica set, with no route from production writers or consumers, distinct hosts and storage from the source; verify each config actually resolves to its intended deployment. Check the target has a primary and healthy secondaries. Two people should independently approve identity before restore. If any identity or emptiness check is uncertain, stop. The following variables are non-secret paths to be supplied by the operator; never point the target config at the source.

## Create and preserve the archive

Run in a private shell on an approved backup host. Substitute absolute paths to the already-created source config and an existing private backup parent. `mktemp` creates a unique private directory; no existing backup is overwritten. Do not use database, collection, query, namespace, exclude or remapping options, including a database in the URI.

```bash
umask 077
SOURCE_CONFIG='/absolute/path/to/source-tools.yaml'
BACKUP_PARENT='/absolute/path/to/private-backups'
backup_dir=$(mktemp -d "$BACKUP_PARENT/mongodb-backup.XXXXXXXX") || exit 1
if mongodump --config="$SOURCE_CONFIG" --oplog --archive="$backup_dir/archive.partial"; then
  if test -s "$backup_dir/archive.partial"; then
    mv "$backup_dir/archive.partial" "$backup_dir/archive" || exit 1
    (cd "$backup_dir" && sha256sum archive > archive.sha256) || exit 1
    printf 'Backup staged in %s\n' "$backup_dir"
  else
    printf 'Empty archive; do not use\n' >&2; exit 1
  fi
else
  printf 'Dump failed; partial archive must not be used\n' >&2; exit 1
fi
```

Record start/end and exit status, source identity, versions, and the checkpoint/reconciliation evidence in a protected manifest. A timeout does not prove a tool or server operation stopped: confirm termination before retrying and keep the partial file quarantined. `sha256sum` verifies bytes against a separately protected trusted checksum, **not** semantic consistency, completeness or authenticity. Encrypt the archive and manifest before off-host transfer; protect the checksum against substitution, retain credentials/keys separately, and test key recovery. Apply approved retention and secure deletion policies; do not claim a backup is recoverable until an isolated restore drill passes.

## Restore into a new isolated target

**Full archive warning:** it contains all dumpable databases, including `admin` and user/role definitions, not only adapter data. Restore can alter authentication/authorization and lock operators out; agree a tested access-recovery plan with the DBA first. Never restore into an existing deployment or use `--drop`. Confirm archive provenance, decryption, checksum, server/FCV compatibility, free space and full target identity and emptiness as above. Confirm the target primary selection (`db.hello()`), network isolation and credential effects; MongoDB-specific restrictions apply. Keep source and target writers and consumers fenced.

After securely placing the archive and trusted checksum together in a private directory, run the commands below. Set the target config to the verified isolated set, with normal primary selection, and independently verify it again immediately before executing. Invoke restore **once**, not once per member; replication distributes it. Do not add `--db`, namespace include/exclude/remapping, `--oplogLimit`, or `--drop`.

```bash
TARGET_CONFIG='/absolute/path/to/target-tools.yaml'
RESTORE_DIR='/absolute/path/to/verified-backup'
(cd "$RESTORE_DIR" && sha256sum -c archive.sha256) || exit 1
mongorestore --config="$TARGET_CONFIG" --stopOnError --oplogReplay --archive="$RESTORE_DIR/archive"
```

Check and record the actual exit status immediately; zero is necessary, not sufficient. If the command errors, times out, is interrupted, the target rolls back, or completion is uncertain, **keep the target isolated**. Confirm whether the process and server work have stopped; do not retry into a partially restored target. Escalate, preserve restricted logs, and obtain authorization to provision a fresh clean target before restarting the entire restore. Never automatically delete, drop or modify the source. `--stopOnError` can still leave partial writes.

## Validate before cutover

1. On the target, rerun `db.hello()` and `rs.status()` in an approved authenticated shell; wait until every intended secondary is healthy and has applied the primary's restore operations. Compare the primary and each secondary's `optime`/`optimeDate` and applied state, not just its `SECONDARY` label. Confirm restored users, roles and operator access as well as adapter and consumer authentication; any issue blocks cutover.
2. For the actual adapter database, compare the four related collections `counters`, `streams`, `stream_events`, and `retention` and their indexes against trusted pre-backup evidence. In an interactive shell explicitly select the verified database with `use <actual-adapter-database>` (substitute its name); inspect on the primary and each secondary using a separately approved read connection:

   On each direct secondary connection, first run `db.getMongo().setReadPref('secondary')`; do not use that connection for writes.

   ```javascript
   db.getCollectionNames().sort()
   for (const n of ['counters', 'streams', 'stream_events', 'retention']) {
     print(n, db.getCollection(n).countDocuments({}));
     printjson(db.getCollection(n).getIndexes());
   }
   ```

   Compare full relevant documents, counters, revisions, event IDs, retention metadata, retry provenance and index definitions with the approved baseline; counts alone cannot prove equality. Restrict outputs containing event data. If a live backup has no trustworthy matching baseline, explicitly record what remains unverified rather than treating a difference as corruption or claiming equality.
3. Start only a compatible, isolated adapter against the verified target, with client writes still blocked. Through the official SDK, compare representative named-stream and `$all` reads against recorded expected IDs, payloads, revisions and commit/prepare positions, including retention-filtered behavior. Reconcile last acknowledged events and unknown write outcomes using durable request evidence; do not infer safety from an ID-only retry. The [retry limits](mongodb-id-retry-compatibility.md) explain unknown outcomes and compatibility. Use a disposable drill stream for an approved append/readback test only after baseline comparisons; that write changes the target and is not a read-only check.
4. Reconcile external checkpoints against restored positions and application side effects. An older restore may require replay and deduplication; a checkpoint ahead of restored data is unsafe. Application owners must approve exact consumer restart positions. Record every validation result and discrepancy.

## Cutover, failure and policy decisions

The database owner, application owner and incident/cutover approver must explicitly sign off on the recovery point, unresolved outcomes, validation, security and potential lost writes before redirecting traffic. Keep the old source fenced; redirect only the authorized endpoints, enable compatible writers in a controlled order, then resume consumers from approved checkpoints and monitor. Do not write to the source as an incidental validation step.

Before target writes begin, abandoning the target and returning to a healthy fenced source may be possible after explicit approval and reconciliation. **After target writes or external side effects begin, rollback is a separate data-loss/divergence decision:** do not simply switch back. Fence both sides, inventory writes and side effects since cutover, reconcile or obtain explicit loss acceptance, and have the owners approve the path. Unknown outcomes remain unknown until reconciled.

The effective recovery point depends on the selected archive, its snapshot boundary and the cutover/reconciliation evidence; neither dump completion time nor an ACK alone establishes a universal RPO. RPO, RTO, retention, drill frequency and acceptable loss are **open policy decisions**, not approved guarantees. Schedule periodic isolated restore drills including credential/key recovery, all-member replication, SDK checks and checkpoint reconciliation; measure actual durations and report failures. No RTO is asserted here.
