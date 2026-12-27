# MongoDB exact-revision retry: provenance and limits

This is experimental behavior, not a production-readiness or full KurrentDB-parity claim. Use a clean, newly created database; no migration is required or provided for this deployment. Do not upgrade existing data on the assumption that it meets these invariants.

## Deployment and restore prerequisites

Every writer and lifecycle operation must participate in the compatible transactional protocol, including the global counter and lifecycle fencing, and the unique stream/generation/revision index must be maintained. Do not run incompatible adapter versions, mixed writers, direct database modifications or other out-of-band writers against the database. Back up and restore events, stream state and markers, counter, metadata, retention and other related state as one consistent database snapshot, preserving indexes and invariants; do not combine independently timed or partial restores. Before resuming writes, ensure incompatible writers cannot access the restored database. **The application does not enforce these deployment, writer-isolation or restore prerequisites.** A marker is not cryptographic or independent proof against external writes, inconsistent restore or corruption.

## Recognition and work

For newly created streams, the transaction sets `retryProvenance: 1` on stream state and append-created event rows. Appends to an existing unmarked stream do not add the marker to that state or its new rows. On an eligible live generation-zero non-system stream without metadata or retention, numeric retry recognition requires the stream marker and the same marker on every candidate row, and verifies the indexed requested revision range, ordered IDs and valid positions. It does not compare contents or establish original request boundaries: a prefix or a range spanning separate appends can match. It returns the last matched event's original position and revision. Replays can reserve counter positions, leaving gaps.

Marked streams do not require a full-history completeness count and are not subject to the 4,096-history limit. Candidate work is proportional to the requested batch/range, not a fixed independent upper bound; index use does not bound latency, contention, memory or total resource use. Missing candidate evidence, metadata, retention or lifecycle ambiguity fail closed; deletion and recreation have their own semantics. A rejection does not establish that the earlier append failed. Scavenge or retention can remove evidence and prevent recognition.

There is no legacy unmarked-stream fallback or bounded full-history count. A missing or unknown stream marker prevents numeric recognition before querying candidate rows; missing or unknown candidate-row markers also fail closed. This applies at every history size, including histories of at most 4,096 entries. The marker requirement applies to numeric recognition, not automatically to the separate `NO_STREAM` initial-append path.

## Evidence and limits

The global counter update provides a transaction conflict point for participating operations; it is not a latency or security guarantee. Controlled tests exercise two-adapter retry races with lifecycle changes, metadata and physical scavenge under specific interleavings. Those cases do not prove all races, failover or authorization revocation safety. The repository also contains a real 100,000-event fixture with command/explain checks; the existence of that test alone is not a general performance or production guarantee. Broader lifecycle, failover and security validation and independent architecture review remain necessary. See [retry compatibility](mongodb-id-retry-compatibility.md) for unknown outcomes and reconciliation.
