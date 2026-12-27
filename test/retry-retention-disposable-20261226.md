# Retention, scavenge and retry positions: pinned reference observations

Run from the repo root:

```sh
PATH="$HOME/.local/share/mise/installs/node/26.15.1/bin:$PATH" \
TS_NODE_TRANSPILE_ONLY=1 node -r ts-node/register test/retry-retention-disposable-20261226.ts
```

This script clears both reference-fixture environment overrides, starts its own disposable pinned KurrentDB 26.1.1 container, and stops it in `finally`. It creates unique streams, scavenges only that container, and restarts only that container. Official SDK 1.1.1. No adapter/Mongo test or shared image build. Two exploratory executions and one assertion-bearing execution completed with exit 0; the latter checks status, returned revision and position, unchanged stream and `$all` reads, and that hidden events are no longer returned by `$all`. An absent `$all` event demonstrates read-level scavenge effect, not independent disk inspection.

Each case writes seed at 0 and A,B at 1,2 with expected revision 0. The retry uses the same IDs and expected revision. All full-batch attempts return revision 2 and B's original position when successful. The prefix retry returns revision 1 and A's position. Results:

| Setup | Before scavenge | After scavenge, same process | After container restart |
| --- | --- | --- | --- |
| `maxCount:1`, A hidden, B visible | success | success, `$all` only returns B | WrongExpectedVersionError |
| `maxCount:1`, no retry before scavenge | not attempted | success, `$all` only returns B | WrongExpectedVersionError |
| `maxCount:2`, seed hidden, A/B visible | success | success, `$all` returns A/B | success |
| no retention, retry A only | success, A position | success | success |
| no retention, append C at 3 before retry A/B | success, B position, not C position | success | success |

Two separate streams covered `maxCount:2` with identical setup. Both hidden-A streams were retried after scavenge and before restart; the second was cold only with respect to retries *before scavenge*, not before restart. The result is consistent with volatile in-memory information surviving scavenge, but does not establish the server's mechanism. Restart was after `$all` confirmed removal for both hidden-A streams and one other stream confirmed scavenge completion. IDs, revisions, data and position of all readable events were unchanged by every retry; `$all` readback was also unchanged immediately before versus after each attempt.

Position assertions compare relative values within the same fresh server: retry A returns A's recorded position; retry A/B returns the original A/B append result's position, including after later C. Absolute commit/prepare offsets depend on log layout and must not be fixture constants. No claim is made for different transaction encodings, mismatched IDs, metadata/type changes, tombstones, truncation modes beyond maxCount, or `$all` data after every retention strategy.

## Safe implications and limits

Do not infer a duplicate from retention-filtered `readStream` alone, and do not manufacture a successful result or a position when the matching events/positions cannot be established. If retry evidence was removed, failing closed with an error/unknown outcome is safer than treating missing proof as success or appending again. Reference behavior itself changes across restart after scavenge, so a retry guarantee needs explicitly scoped durable evidence and lifecycle semantics; these experiments do not specify its implementation. Check evidence, expected revision, lifecycle state and response position atomically with writes, including concurrent delete/recreate and competing writers; no such atomicity or uncertain-commit recovery is established here. Original appends were acknowledged; no lost-response, failover, multi-process race, or Mongo parity was tested. Full suite not run.
