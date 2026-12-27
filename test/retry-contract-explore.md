# Exact-revision retry: additional reference observations

Exploratory official-client probe, run on 2026-12-26 against the pinned disposable KurrentDB 26.1.1 fixture and, for the first case, the in-process adapter with disposable single-node MongoDB 7. No k3d or adapter image rebuild was used. Run from the repository root with Node 26.15.1:

```sh
PATH="$HOME/.local/share/mise/installs/node/26.15.1/bin:$PATH" \
TS_NODE_TRANSPILE_ONLY=1 node -r ts-node/register test/retry-contract-explore.ts
# Run the adapter regression against its disposable MongoDB fixture:
PATH="$HOME/.local/share/mise/installs/node/26.15.1/bin:$PATH" \
TS_NODE_TRANSPILE_ONLY=1 RETRY_BACKEND=mongo node -r ts-node/register test/retry-contract-explore.ts
```

Each reference case uses a new stream, writes seed at 0, A and B at 1 and 2, and retries at expected revision 0 except the offset case. Full IDs, data and revisions are checked after each retry.

| Retry                                          | Reference outcome      | Final stream                |
| ---------------------------------------------- | ---------------------- | --------------------------- |
| A,B                                            | success, revision 2    | seed,A,B                    |
| A                                              | success, revision 1    | seed,A,B                    |
| A,B,C                                          | wrong expected version | seed,A,B                    |
| A,C or C,B                                     | wrong expected version | seed,A,B                    |
| Same A,B IDs, different JSON data              | success, revision 2    | seed,A,B with original data |
| A,B after separately appending C at revision 3 | success, revision 2    | seed,A,B,C                  |
| A,B at expected revision 1                     | wrong expected version | seed,A,B                    |
| A,A                                            | wrong expected version | seed,A,B                    |

The reference assertion run passed all nine cases. Before the fix, the Mongo adapter returned WrongExpectedVersionError on the first exact retry. After the fix, all nine pass through the official SDK, including checks that successful retries return the stored final event's position (or the original batch position), and readback verifies unchanged IDs and content.

## MongoDB implementation scope and verification

**Update 2026-12-27:** The paragraph below describes the earlier candidate, not the current experimental provenance implementation. See `doc/mongodb-numeric-retry-limit.md` for current assumptions and outstanding verification. In particular, soft delete previously used a no-op counter update; a deterministic two-adapter test reproduced a retry ACK after soft delete committed. Soft delete now makes a real counter write, and both commit orders passed on a disposable replica set.

Numeric retries are recognized only for non-system, live, non-recreated streams, safe nonnegative expected revisions, nonempty contiguous ID-matching rows, known safe positions, a complete stored revision range, and no stream metadata or retention record. IDs, not payload, determine a match. Prefix and later-write matches return the last matched event's original position and revision. Tombstones retain their existing error; uncertain lifecycle, metadata/retention, missing rows and nonmatches return the existing wrong-expected response. NO_STREAM behavior is unchanged. The full-range indexed count may be costly on long streams. This assumes the adapter's unique revision index and all writers participate in its global counter protocol; direct or mixed-version out-of-band writes are not covered. The counter is already incremented for mismatches and replay.

The 2026-12-26 disposable single-node replica-set run passed the nine cases and 60 separate-worker races: 30 same-ID races acknowledged both attempts; 30 different-ID races acknowledged exactly one, rejected the other, and read back exactly one batch. Each side won in both categories. `test/retry-mongo-safety.ts` passed retention, soft-delete/recreate, and tombstone fail-closed cases. These tests use an in-process adapter, not public bootstrap, and do not establish behavior under failover, uncertain commits, mixed versions, out-of-band mutations, or concurrent lifecycle changes. This is not full reference parity. Existing exploratory observations remain separate.
