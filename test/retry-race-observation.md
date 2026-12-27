# Concurrent exact-revision retry exploration

On 2026-12-26, a disposable pinned KurrentDB 26.1.1 fixture and an in-process MongoDB adapter with a disposable single-node replica set were tested using separate official-client worker isolates. Each of 30 same-ID and 30 different-ID races per backend started from a seed at revision 0; both contenders appended two events with `streamState: 0n`. In same-ID cases payload labels differed so the winning payload was observable. Every readback contained exactly the seed and the winning pair at revisions 0–2, with no partial batch or duplicate. Both contenders won some races, including when sent second.

For same-ID races, the reference returned one success and one `DeadlineExceededError` in all 30 cases; the Mongo adapter returned one success and one `WrongExpectedVersionError`. For different IDs, both returned one success and one `WrongExpectedVersionError` in all 30 cases. A deadline is an unknown client outcome, not proof of rejection. The reason for the reference timeouts was not established.

The original measured runs produced listener-count warnings. The harness listener cleanup was subsequently changed but the 30-iteration measurements were not repeated with that revised harness. There was no server-side gate proving that both operations reached a particular transaction boundary concurrently. No election, multi-adapter case, delayed original commit, or exact-content retry was established by this experiment. Do not treat it as proof of safe retry after an unknown outcome.

Reproduce from the repository root with Node 26.15.1:

```sh
PATH="$HOME/.local/share/mise/installs/node/26.15.1/bin:$PATH" \
TS_NODE_TRANSPILE_ONLY=1 node -r ts-node/register test/retry-race-disposable-20261226.ts
PATH="$HOME/.local/share/mise/installs/node/26.15.1/bin:$PATH" \
TS_NODE_TRANSPILE_ONLY=1 RACE_BACKEND=mongo node -r ts-node/register test/retry-race-disposable-20261226.ts
```
