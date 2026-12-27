# Exact-revision same-ID retry observation

Observed 2026-12-26 using Node 26.15.1, official `@kurrent/kurrentdb-client` 1.1.1, the repository reference fixture (KurrentDB 26.1.1, image digest `sha256:e5c9d59716174a4a47f9d54d6ce45aaaca48114b7ee668135aeb9f16934d74c8`), and the repository in-process Nest adapter fixture with disposable single-node `mongo:7` replica set. No existing cluster is used. Run from the repository root:

```sh
PATH="$HOME/.local/share/mise/installs/node/26.15.1/bin:$PATH" \
TS_NODE_TRANSPILE_ONLY=1 node -r ts-node/register test/retry-exact-revision-probe.ts
```

Each case creates a fresh stream with an independently generated seed ID at revision 0 using `NO_STREAM`. A single JSON event with a fresh ID is appended or retried with `streamState: 0n`. SDK reads before and after the retry check the exact IDs and revisions. A different-ID append with the same stale revision is a negative control. The script asserts the complete read sequence and observed SDK outcomes; it exits nonzero on mismatch and prints the IDs and outcomes.

| Scenario | Reference SDK result | Mongo adapter SDK result | Final SDK read |
| --- | --- | --- | --- |
| Original acknowledged at revision 1, same event retried at expected revision 0 | success, next expected revision 1 | `WrongExpectedVersionError` (its `name` is `Error`, code undefined) | seed at 0, same event ID at 1; no duplicate |
| Original not sent, then same intended event submitted at expected revision 0 | success, next expected revision 1 | success, next expected revision 1 | seed at 0, intended event ID at 1; no duplicate |

In both cases on both servers, a subsequent *different-ID* append at expected revision 0 returned `WrongExpectedVersionError`; the final stream remained unchanged. The two servers therefore differ in SDK-visible status for the tested already-committed exact retry, despite identical observed final events. Two full executions passed, including one after adding explicit status assertions.

**Limits:** The no-write case deliberately does not send the original request; it is not an injected precommit abort or a failed network request. The committed original was acknowledged, not an actual lost response. No in-flight race, failover, election, partial batch, multiple events, changed content with the same ID, restart, or durability claim is tested. Reads establish a point-in-time sequence, not that an unknown operation has settled. This serial experiment alone does not justify retrying an uncertain operation or prove atomic CAS under concurrency. The adapter fixture is an in-process test server rather than public process bootstrap; MongoDB is single-node. Only the focused probe ran; no full repository suite was run.
