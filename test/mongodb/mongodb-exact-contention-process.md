# Cross-process exact-revision contention

`mongodb-exact-contention-process.e2e-spec.ts` starts two standalone adapter OS processes and separate official-SDK worker processes against an isolated single-member MongoDB 7 replica set. A live official-client `$all` subscription is active during six controlled contention rounds on a single stream. Each round submits distinct event IDs at the same numeric expected revision.

MongoDB's test-only `hangBeforeCommitingTxn` holds the selected writer's transaction. The test correlates its session and transaction to the server's `$currentOp`, and requires server-side evidence that the peer's counter command arrived before releasing the failpoint. The designated winner alternates, so each adapter wins three rounds. Each round requires exactly one SDK ACK and one `WrongExpectedVersionError`; an unknown outcome is not counted as success.

The active subscription is compared with official-SDK stream readback and independent majority database readback for event IDs, revisions and both position components. A bounded quiet interval and a final sequence check detect extra observed subscription deliveries during the test. The separate `CONTENTION_NEGATIVE_CONTROL=omit-middle` run is expected to fail at the ID-sequence assertion; it removes an item from the assertion input, not from the production subscription path.

Run from the repository root with Node.js 26.15.1 and Docker:

```sh
NODE_OPTIONS=--experimental-vm-modules npx jest --config test/jest-e2e.json --runInBand mongodb-exact-contention-process.e2e-spec.ts
```

This is a bounded, healthy-database test using two separate local adapter processes and a single-member replica set. It does not establish multi-node durability, election recovery, multi-host isolation, indefinite absence of duplicates or general exactly-once behavior. Timeouts bound the test's wait but do not by themselves cancel underlying work. The test and helpers own their fixture resources; they do not require k3d.
