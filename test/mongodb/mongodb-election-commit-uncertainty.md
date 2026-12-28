# Election, in-flight commit and uncertain response

These regressions exercise the MongoDB adapter with the official Node client, an active `$all` subscription and an isolated three-member MongoDB 7 replica set. They do not use an existing cluster. They cover bounded scenarios, not every election, network partition, rollback or failover outcome.

1. `mongodb-election-live-write.e2e-spec.ts` holds a request at the adapter boundary while a paused primary and a paused secondary prevent a new majority. In the observed run, the SDK received `UnknownError`. After the original adapter call settled and the replica set recovered, a read found only the seed; the test retried the same event with the same exact expected revision. Subscription and independent readback matched the resulting IDs, revisions and positions. This gate is **before** the database transaction; an absence read alone is not general proof that a genuinely uncertain commit can never finish later.
2. `mongodb-commit-flight-live.e2e-spec.ts` holds the target transaction's real `commitTransaction` inside MongoDB's `hangBeforeCommitingTxn` failpoint, before commit logic. The test correlates the target insert and held server command by session and transaction number, then triggers an election while the old member remains paused. A test-only response gate forces the official SDK's regular Append RPC to return `DeadlineExceededError` before the held command is released. In the observed run, the adapter backend had already settled during the election; the gate, not the election alone, caused the SDK deadline. After the held command is released and the backend has settled, a majority read finds the target event exactly once; the test does not blindly retry it. The active subscription and independent readback match the expected IDs, revisions and both position components. A bounded quiet interval checks for late duplicate delivery, not indefinite absence of duplicates.
3. `mongodb-postcommit-election-live.e2e-spec.ts` uses MongoDB's `participantReturnNetworkErrorForCommitAfterExecutingCommitLogic` failpoint and correlates the target insert with the server's `HostUnreachable` commit response. After the adapter backend returns success, a test-only gate withholds its response; the **official SDK** then returns `DeadlineExceededError`. A separate majority read establishes visibility before election. Following election and backend settlement, exact readback reconciles the already-committed ID without a new application append; the active subscription and readback agree on IDs, content, revisions and positions. The timeout is deliberately caused by the response gate, not evidence that the MongoDB failpoint closed a real network connection. The test server advertises no BatchAppend support to exercise the SDK's regular Append route.

The `omit-middle` negative control is a separate run and must fail its event-sequence assertion. It tests that the assertion detects an omitted item; it does not inject loss into the production subscription path. The commit-flight test also has a `duplicate-middle` assertion control. These checks do not prove general exactly-once delivery, safe blind retry, or all possible late-commit and rollback races.

Run from the repository root with Node.js 26.15.1 and Docker:

```sh
NODE_OPTIONS=--experimental-vm-modules npx jest --config test/jest-e2e.json --runInBand \
  mongodb-election-live-write.e2e-spec.ts \
  mongodb-commit-flight-live.e2e-spec.ts \
  mongodb-postcommit-election-live.e2e-spec.ts
```

To check the omit-middle negative control for a particular file, repeat its command with `ELECTION_NEGATIVE_CONTROL=omit-middle`; the run is expected to fail.
