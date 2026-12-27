# Retry across append boundaries: observed behavior

On 2026-12-27, ran `test/retry-separate-append-probe-20261227.ts` with Node 26.15.1 and official Node SDK 1.1.1, against the disposable pinned KurrentDB 26.1.1 reference fixture (digest `sha256:e5c9d59716174a4a47f9d54d6ce45aaaca48114b7ee668135aeb9f16934d74c8`) and the current in-process MongoDB adapter candidate backed by a disposable single-node `mongo:7` replica set. Reference environment overrides are cleared by the script. No k3d, shared image build or retag, or production changes. Both fixtures are disposed.

Each scenario uses a fresh stream and identical event IDs and content on retry. A seed is written at revision 0; A and B occupy revisions 1 and 2. Retry uses `streamState: 0n`. Exact ID, type, JSON data, revision and position are compared before and after the retry. On success, the script asserts returned revision and position match the last requested stored event.

| Original requests | Retry | Reference SDK | Mongo candidate SDK |
|---|---|---|---|
| A at expected 0; B at expected 1 (separate requests) | [A,B] | success, rev 2, position 1841/1841 (B) | success, rev 2, position 3/3 (B) |
| [A,B] at expected 0 (one request) | [A] | success, rev 1, position 2205/2205 (A) | success, rev 1, position 7/7 (A) |

In all four cases, full readback before and after was identical: precisely seed, A and B, with original IDs, type, data, revisions and positions. Position numbers are fixture-specific commit/prepare pairs, not comparable across backends. The reference result establishes that this particular cross-request acknowledgment is reference behavior, not by itself a Mongo/reference discrepancy; it does not mean that a single [A,B] request originally committed. The prefix acknowledgment similarly does not mean the original request contained only A.

Run: `PATH="$HOME/.local/share/mise/installs/node/26.15.1/bin:$PATH" TS_NODE_TRANSPILE_ONLY=1 node -r ts-node/register test/retry-separate-append-probe-20261227.ts` (exit 0). The script records outcomes rather than assuming success, while asserting unchanged readback and correctness of any successful returned position. This is one serial run on fresh live streams: it does not establish behavior for changed payloads, concurrency, unknown outcomes, lifecycle/retention, restart or failover, or full production compatibility. Mongo uses the current uncommitted candidate and test-only in-process server, not a deployed public bootstrap.
