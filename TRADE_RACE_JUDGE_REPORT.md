# TradeRace — Independent Technical Judge Report

Judged on 2026-08-24 in `windows/amd64` with Go 1.25.2. The winner is **Candidate B**.

## Executive leaderboard

| Rank | Candidate | Score | Judge Tests | Race | Critical Bugs |
| ---- | --------- | ----: | ----------: | ---- | ------------: |
| 1 | B | **94** | 14/14 common behaviors; 1 targeted defect | PASS | 0 |
| 2 | A | **75** (79 raw, race cap) | 14/14 common behaviors; 6 failing targeted probes | **FAIL** on judge alias-race probe | 0 |
| 3 | C | **70** (77 raw, over-dedup cap) | 14/14 common behaviors; 4 targeted defects | **FAIL** at production `store.go:154` | 1 |

All three preserved the central economic invariant in the common single-engine scenarios, including lost responses, retry/reconciliation races, 96-way recovery storms, and explicit-ID legitimate identical orders. The ranking is decided by what happened outside those happy architectural assumptions:

- B remained economically correct and race-clean. Its only proven defect was misclassifying a plain request timeout as definitely non-uncertain; the execution was still recoverable.
- A remained economically at-most-once, but exposed store-owned memory, returned false failures for already-confirmed orders, ignored follower cancellation, and failed to enforce its configured attempt timeout.
- C had the best query-before-resend protocol, but its automatic ID generator has only a 16-bit per-engine namespace. Separate legitimate trades from separate engine instances provably collide and are over-deduplicated. C also has a direct production data race and a store publication gap.

## Submission mapping and integrity

The literal sibling paths `../candidate-A`, `../candidate-B`, and `../candidate-C` were absent. The workspace contained exactly three submissions, so I used the deterministic lexical mapping below. Folder names were not used as evidence or as a scoring signal.

| Anonymous ID | Immutable source folder | Judge work copy |
| --- | --- | --- |
| A | `C:\benchmark\0xAlpha benchmark` | `C:\benchmark\work\A` |
| B | `C:\benchmark\codex benchmark` | `C:\benchmark\work\B` |
| C | `C:\benchmark\glm5.3 benchmark` | `C:\benchmark\work\C` |

The originals were never edited. After all judge work, every original file was SHA-256 compared with its counterpart in the work copy and all three comparisons reported `ALL_ORIGINAL_FILES_BYTE_IDENTICAL_TO_WORK_COPY`. Judge-only files are:

- `work/A/judge_adversarial_test.go`
- `work/B/judge_adversarial_test.go`
- `work/C/engine/judge_adversarial_test.go`
- `work/C/store/judge_adversarial_test.go`

The first test attempt could not use the sandbox-denied user Go cache. All recorded results below use per-candidate `GOCACHE` directories inside `C:\benchmark`; that infrastructure failure is not attributed to any candidate. Go's race detector also initially found global CGO disabled, so I installed a portable GCC 16.1.0 under `C:\benchmark\.tools`, set `CGO_ENABLED=1` and an absolute `CC`, and reran every required race command.

## Baseline results on untouched submissions

| Candidate | `go test ./... -count=1` | `go vet ./...` | `go test -race ./... -count=1` | Own tests |
| --- | --- | --- | --- | ---: |
| A | PASS (`traderace` 1.405s) | PASS, no output | PASS (`traderace` 2.430s) | 14 |
| B | PASS (`traderace` 0.308s) | PASS, no output | PASS (`traderace` 1.352s) | 12 |
| C | PASS (`engine` 0.389s, `exchange` 0.338s) | PASS, no output | PASS (`engine` 1.410s, `exchange` 1.348s) | 17 |

Each untouched suite also passed with randomized ordering using `go test ./... -shuffle=on -count=10`. Passing candidate tests did not earn independent correctness credit by itself.

## Independent behavioral matrix

`PASS` means the judge asserted the economic ledger, not merely a returned status.

| Test | A | B | C | Evidence standard |
| --- | --- | --- | --- | --- |
| J1 normal execution | PASS | PASS | PASS | one intent, one venue execution |
| J2 failure before execution | PASS | PASS | PASS | retries recover to exactly one |
| J3 execute then lose response | PASS | PASS | PASS | exactly one economic execution |
| J4 repeated uncertain failures | PASS | PASS | PASS | repeated cycles, one execution |
| J5 retry vs reconciliation race | PASS | PASS | PASS | simultaneous drivers, one execution |
| J6 96-way recovery storm | PASS | PASS | PASS | all callers converge, one execution |
| J7 two explicit-ID identical trades | PASS | PASS | PASS | two independent IDs, two executions |
| J8 BUY then SELL | PASS | PASS | PASS | two independent executions |
| J9 128 independent mixed-fault orders | PASS | PASS | PASS | 128 executions, no interference |
| J10 exact intent replay | PASS invariant; Submit replay reports an error | PASS | PASS | final economic count is one |
| J11 common suite under `-race` | PASS | PASS | PASS | own + common paths |
| J12 250-round high contention | PASS | PASS | PASS | 16 concurrent recoveries per round |
| J13 persistent-failure boundedness | PASS | PASS | PASS | exactly three configured attempts |
| J14 goroutine stability | PASS | PASS | PASS | post-run growth stayed within +8 tolerance |
| J15 persistent failure is not success | PASS | PASS | PASS common case; **FAIL** for NaN/+Inf | no fabricated execution |

The common matrix was deliberately API-adapted but behaviorally equivalent. Candidate-specific tests were used only after the common tests and are reported separately.

### Stress evidence

- J5/J6/J10/J12 passed **100 repetitions** for each candidate. J12 alone therefore exercised 25,000 logical orders and 400,000 concurrent recovery calls per candidate.
- J5/J6/J10 passed **1,000 repetitions** for each candidate.
- J5/J6/J10/J12 passed **20 repetitions under `-race`** for each candidate.
- Package test times for the 100-run contention group were A 0.885s, B 0.609s, and C 1.137s. These are local runtime observations, not score inputs.
- No deadlock, infinite internal retry loop, or uncontrolled residual goroutine growth was observed in the common suites.

## Per-candidate analysis

### Candidate A

#### Architecture and correctness mechanism

- Logical identity: caller-supplied `ClientOrderID` or a 96-bit random `C-...` ID.
- Venue idempotency: `exchange.Sim` stores executions in a mutex-protected map keyed by client order ID; replay returns the original execution.
- States: `PENDING`, `UNRESOLVED`, `CONFIRMED`, `FAILED`.
- Retry: a bounded per-drive loop; all non-rejection errors are treated as uncertain and resend the same key.
- Reconciliation: query first; if found, confirm from venue data; if absent, call the same engine recovery path.
- Coordination: an engine-wide mutex protects a per-ID single-flight map. It does not serialize network work for unrelated IDs. The store and simulated exchange each use short-held global mutexes.
- Lifecycle: reconciliation creates a configured worker pool per pass; no persistent background goroutine.

#### Strengths

- All common economic tests passed, including 1,000 repeated recovery/race/replay runs.
- Separate identical-looking trades are preserved when given distinct IDs.
- Retry budgets end in an honest `UNRESOLVED` state rather than fabricated success.
- Candidate tests are broad: lost-before, lost-after, stalled response, reconciliation race, recovery storm, independent orders, state errors, racing store confirmation, and a 96-order chaos workload.

#### Proven bugs

- A-01: shallow `Record` copies expose the store's internal `Fill`; deterministic corruption and a race were reproduced.
- A-02: `Recover` recontacts the venue even when the store already has a terminal confirmation, so an outage turns known success into `ErrExhausted` with a nil execution.
- A-03: if reconciliation confirms after the last response loss but before `settleUnresolved`, the submit path returns `State=CONFIRMED`, `Execution=nil`, and `ErrExhausted`.
- A-04: a same-ID single-flight follower waits only on `f.done` and ignores its own canceled context.
- A-05: the supplied flaky transport uses an unconditional `time.Sleep`, so a configured 10ms attempt timeout took about 300.7ms.

#### Design risks and quality issues

- `reconciler.New` does not cap a positive worker count, and `Pass` starts exactly that many goroutines even for an empty scan (`reconciler.go:34-37,61-73`).
- `resolve` discards engine recovery errors (`reconciler.go:105-110`); callers must infer trouble from `Summary.Unresolved`.
- Exact `SubmitKeyed` replay reports “already exists” instead of returning the known result. This passed J10's required economic count but is weaker idempotent API behavior than B or C.

#### Race and stress

The untouched race suite and the common judge race suite passed. The targeted snapshot test failed `-race`: two callers obtained what the store documents as copied records but raced on the same store-owned `Fill`. I treat this as a real production API race because `Store` explicitly promises callers never receive internal references.

#### Score

| Category | Points |
| --- | ---: |
| Core correctness | 29/30 |
| Independent adversarial tests | 19/25 |
| Concurrency safety | 11/15 |
| Failure/recovery design | 5/10 |
| Architecture/code quality | 6/8 |
| Candidate regression tests | 5/5 |
| Resource/lifecycle safety | 2/4 |
| Simplicity/surgical design | 2/3 |
| **Raw** | **79/100** |
| **Final** | **75/100** |

Applied cap: production-owned mutable state exposed a judge-detected race, so the race cap limits the total to 75. No duplicate-economic-execution, over-deduplication, or challenge-bypass cap was applied.

### Candidate B

#### Architecture and correctness mechanism

- Logical identity: `Intent.ID`; `Strategy` combines a caller-provided instance namespace with an atomic counter.
- Venue idempotency: `sync.Map.LoadOrStore` is the economic commit point. A reused key with different intent is rejected as an idempotency conflict.
- States: `PENDING`, `RECOVERING`, `UNCERTAIN`, `EXECUTED`.
- Retry: bounded to 1–64 attempts per recovery; every attempt uses the immutable stored intent and same ID.
- Reconciliation: lookup first and record venue truth, otherwise retry. `ReconcileAll` uses a capped 1–32 worker pool and returns joined unresolved errors.
- Coordination: per-order entry mutexes and a concurrent venue map. Concurrent same-ID requests may all reach the venue, but only one atomic economic commit wins.
- Lifecycle: no background loops; reconciliation goroutines are bounded and joined.

#### Strengths

- All common, stress, shuffled, and race suites passed.
- It is the smallest production implementation by nonblank Go line count and has the clearest atomic economic commit.
- Same-intent `Submit` replay returns the original execution; different payload under the same ID is rejected.
- Worker and retry configuration are explicitly bounded.
- Store snapshots deep-copy `Execution`, avoiding A's alias defect.
- Failure errors remain useful and unwrap to both recovery exhaustion and the last delivery cause.

#### Proven bug

- B-01: `context.DeadlineExceeded` is considered non-uncertain unless wrapped in the candidate-specific `DeliveryError`. A venue that executed and then returned a plain timeout left the record `PENDING`, `UncertaintyObserved=false`, while one venue execution already existed. Reconciliation can still repair it, so this is a state/error-classification defect, not an economic duplication.

#### Design risk

- Recreating `NewStrategy("restart")` resets its counter. Two separate first trades then both become `restart-1` and collapse to one execution if the caller reuses that namespace. This is recorded as a deployment precondition/design risk rather than a critical cap because the namespace is explicitly caller-supplied and process restart was not part of the common contract.

#### Race and stress

The untouched suite, the complete own-plus-common judge suite, and 20 repeated contention runs all passed under `-race`. No production race, deadlock, leaked worker, or unbounded internal loop was found.

#### Score

| Category | Points |
| --- | ---: |
| Core correctness | 30/30 |
| Independent adversarial tests | 23/25 |
| Concurrency safety | 15/15 |
| Failure/recovery design | 8/10 |
| Architecture/code quality | 7/8 |
| Candidate regression tests | 4/5 |
| Resource/lifecycle safety | 4/4 |
| Simplicity/surgical design | 3/3 |
| **Final** | **94/100** |

No critical cap was applied.

### Candidate C

#### Architecture and correctness mechanism

- Logical identity: explicit `ClOrdID`, or `<four-hex-digit engine prefix>-<sequence>` for empty IDs.
- Venue idempotency: a mutex-protected execution map keyed by client order ID; duplicate in-flight requests join one `pendingRequest`.
- States: `CREATED`, `SENDING`, `UNKNOWN`, `EXECUTED`.
- Retry: bounded attempts. Every submit error triggers status polling; resend is intended only after `NOT_FOUND`.
- Reconciliation: the same `Recover` entry point used by normal retry, protected by a per-order lease.
- Coordination: per-order lease and entry mutexes; short-held global map/accounting locks. A background reconciler has one stoppable goroutine.
- Accounting: the store keeps a separate execution log and net position.

#### Strengths

- Best recovery protocol concept: it queries exchange truth after every submit error and avoids blind resend when status is `EXECUTED` or `PROCESSING`.
- All common economic and stress scenarios passed.
- The per-order lease gives deterministic same-intent serialization without globally blocking unrelated orders.
- Candidate tests are the broadest: 17 tests cover engine, exchange deduplication, pending joins, cancellation, background reconciler shutdown, accounting, and chaos.
- Common lifecycle tests found no leaks, deadlocks, or runaway retries.

#### Proven bugs

- C-01: automatic IDs have only 16 bits of engine namespace. In one run, distinct trades 343 and 446 both received `17cb-000001`; 447 legitimate submit calls produced only 446 executions. At 65,537 first submissions from separate engine instances, collision is mathematically guaranteed.
- C-02: validation accepts `NaN` and positive infinity because it checks only `Qty <= 0`. Each invalid order returned nil error and created one economic execution.
- C-03: `RecordExecution` publishes `StateExecuted`, unlocks the order, and only then appends the execution/accounting data under another mutex. The judge deterministically observed an `EXECUTED` record with no execution log entry and zero position.
- C-04: `Store.Create` publishes `e`, unlocks `Store.mu`, then reads `e.rec` without `e.mu`. A concurrent transition produced a race with a production frame at `store.go:154`.

#### Design risks and quality issues

- If status lookup itself errors, `Recover` immediately continues to another submit (`engine.go:156-163`) even though absence was not confirmed. The built-in idempotent exchange preserves safety, but this contradicts the source comment and weakens defense in depth.
- Exchange deduplication returns the first receipt for a reused key without checking that a direct exchange caller supplied the same payload. The engine store normally prevents this path.
- `Engine.New` accepts nil exchange/store dependencies and defers failure to a panic on use.

#### Race and stress

The untouched and common race suites passed. The targeted publication test reliably failed with the race detector citing `traderace/store.(*Store).Create` at `store.go:154`. The per-order lease scenarios themselves remained race-clean under repeated contention.

#### Score

| Category | Points |
| --- | ---: |
| Core correctness | 23/30 |
| Independent adversarial tests | 19/25 |
| Concurrency safety | 11/15 |
| Failure/recovery design | 9/10 |
| Architecture/code quality | 5/8 |
| Candidate regression tests | 5/5 |
| Resource/lifecycle safety | 4/4 |
| Simplicity/surgical design | 1/3 |
| **Raw** | **77/100** |
| **Final** | **70/100** |

Applied caps: the production race would cap C at 75; the lower, controlling cap is 70 because legitimate independent auto-ID trades were over-deduplicated. No duplicate-economic-execution or challenge-bypass cap was applied.

## Head-to-head comparison

| Dimension | A | B | C |
| --- | --- | --- | --- |
| Uncertain execution handling | retries same key; reconciliation queries | retries same key; explicit uncertainty type | **queries before deliberate resend** |
| Idempotency model | mutex map by client ID | **atomic `LoadOrStore`, payload conflict check** | mutex map plus pending-request join |
| Retry safety | economically safe via venue key; false failure after confirmation | economically safe; bounded 1–64 | economically safe via query + venue key |
| Reconciliation safety | direct confirmation can expose settle race | concurrent work converges through idempotent complete | **same per-order lease as retry** |
| Concurrency design | per-ID single-flight; shallow snapshot defect | **per-entry lock + atomic venue commit** | per-order lease; `Create` publication race |
| Legitimate duplicate-looking trades | pass with distinct IDs | pass with distinct IDs | pass explicit IDs; **fail automatic multi-engine IDs** |
| Code complexity | medium, 746 nonblank production Go lines | **smallest, 544** | largest, 846 plus split accounting locks |
| Candidate test quality | strong, 14 tests | good, 12 tests | **best, 17 tests** |
| Failure recovery | honest unresolved state; timeout/context defects | honest errors; plain timeout mislabeled | **strongest protocol**, honest unknown state |

## Developer bug reports

### A-01 — escaped store snapshot and race

```text
BUG ID: A-01
CANDIDATE: A
CLASSIFICATION: PROVEN BUG
SEVERITY: HIGH
FILE: internal/store/store.go
LINE: 21, 60-67, 108-122
SCENARIO: Confirm an order, call Get, mutate returned Record.Fill, then Get again; repeat with two callers under -race.
ROOT CAUSE: Record is copied shallowly, but Fill is a pointer to store-owned mutable memory.
EXPECTED: A returned snapshot cannot mutate the authoritative store and independent callers do not share mutable storage.
ACTUAL: The second Get returned ExecutionID="caller-corruption"; -race detected concurrent access to the shared Fill.
REPRODUCTION: go test ./... -run '^TestJudgeA_StoreSnapshotIsolation$' -count=1; go test -race ./... -run '^TestJudgeA_StoreSnapshotConcurrentAccess$' -count=1
WHY IT MATTERS: External consumers can corrupt confirmed execution identity and create races despite Store's concurrency-safe snapshot contract.
```

### A-02 — known confirmation recontacts failed venue

```text
BUG ID: A-02
CANDIDATE: A
CLASSIFICATION: PROVEN BUG
SEVERITY: HIGH
FILE: internal/engine/engine.go
LINE: 113-119, 149-189, 195-208
SCENARIO: First submit confirms; the venue then becomes unavailable; call Recover on the confirmed ID.
ROOT CAUSE: Recover reads the record only for its intent and never short-circuits StateConfirmed before drive/run.
EXPECTED: Return the stored confirmed execution without network I/O.
ACTUAL: {State:CONFIRMED Execution:nil Attempts:2} plus ErrExhausted after unnecessary venue calls.
REPRODUCTION: go test ./... -run '^TestJudgeA_ConfirmedRecoveryDoesNotRecontactVenue$' -count=1 -v
WHY IT MATTERS: A network outage turns durable known success into a false failure, encouraging needless operator retry/reconciliation.
```

### A-03 — reconciliation win still returns exhaustion

```text
BUG ID: A-03
CANDIDATE: A
CLASSIFICATION: PROVEN BUG
SEVERITY: HIGH
FILE: internal/engine/engine.go
LINE: 195-208
SCENARIO: Venue commits, response is lost, reconciliation confirms while Execute is still returning, then the one-attempt submit settles.
ROOT CAUSE: settleUnresolved notices that state became CONFIRMED but always constructs ErrExhausted and never returns the stored fill.
EXPECTED: Return the now-known confirmation consistently.
ACTUAL: {State:CONFIRMED Execution:nil Attempts:1} with ErrExhausted.
REPRODUCTION: go test ./... -run '^TestJudgeA_ReconciliationWinReturnsConfirmation$' -count=1 -v
WHY IT MATTERS: The exact retry/reconciliation race in the benchmark yields contradictory state and error information.
```

### A-04 — single-flight follower ignores cancellation

```text
BUG ID: A-04
CANDIDATE: A
CLASSIFICATION: PROVEN BUG
SEVERITY: MEDIUM
FILE: internal/engine/engine.go
LINE: 123-128
SCENARIO: A leader is blocked in a same-ID recovery; a follower uses a 20ms context deadline.
ROOT CAUSE: Follower waits on <-f.done without selecting on ctx.Done().
EXPECTED: The follower returns when its own context expires.
ACTUAL: It remained blocked past 100ms and returned only after the leader was released.
REPRODUCTION: go test ./... -run '^TestJudgeA_SingleFlightFollowerHonorsContext$' -count=1 -v
WHY IT MATTERS: Recovery storms can retain canceled callers behind one slow request.
```

### A-05 — configured attempt timeout is not enforced

```text
BUG ID: A-05
CANDIDATE: A
CLASSIFICATION: PROVEN BUG
SEVERITY: MEDIUM
FILE: internal/exchange/faults.go; internal/engine/engine.go
LINE: faults.go:68-72; engine.go:160-162
SCENARIO: Stall a response for 300ms with AttemptTimeout=10ms.
ROOT CAUSE: Flaky.Execute calls time.Sleep rather than waiting on a timer select with ctx.Done().
EXPECTED: The attempt returns around its 10ms deadline and recovery proceeds.
ACTUAL: Submit returned after approximately 300.7ms.
REPRODUCTION: go test ./... -run '^TestJudgeA_AttemptTimeoutActuallyBoundsAttempt$' -count=1 -v
WHY IT MATTERS: Request-timeout and bounded-latency guarantees are ineffective against the candidate's own stalled-response transport.
```

### B-01 — plain request timeout loses uncertainty state

```text
BUG ID: B-01
CANDIDATE: B
CLASSIFICATION: PROVEN BUG
SEVERITY: MEDIUM
FILE: engine.go; store.go
LINE: engine.go:71-78,172-175; store.go:88-98
SCENARIO: A valid venue adapter commits exactly once, then returns context.DeadlineExceeded without a DeliveryError wrapper.
ROOT CAUSE: isUncertain recognizes only *DeliveryError with Uncertain=true.
EXPECTED: Record StateUncertain and UncertaintyObserved=true.
ACTUAL: State=PENDING, uncertainty=false while venue executions=1.
REPRODUCTION: go test ./... -run '^TestJudgeB_RequestTimeoutIsMarkedUncertain$' -count=1 -v
WHY IT MATTERS: A canonical in-spec request timeout is represented as definitely non-uncertain, making observability and operational decisions wrong even though later reconciliation can repair the record.
```

### C-01 — automatic identity space over-deduplicates legitimate trades

```text
BUG ID: C-01
CANDIDATE: C
CLASSIFICATION: PROVEN BUG
SEVERITY: CRITICAL
FILE: engine/engine.go
LINE: 89-96, 106-109
SCENARIO: Separate Engine instances share the supported store/exchange and each submits a first, empty-ID, identical-looking legitimate trade.
ROOT CAUSE: New uses only two random bytes for the engine prefix and every Engine sequence starts at one.
EXPECTED: Every Submit call receives a fresh identity and executes independently.
ACTUAL: Trades 343 and 446 both received "17cb-000001"; 447 submissions yielded 446 economic executions. Collision is guaranteed by 65,537 instances.
REPRODUCTION: go test ./engine -run '^TestJudgeC_AutoIdentityCollisionAcrossEngines$' -count=1 -v
WHY IT MATTERS: The system violates legitimate-trade independence by treating distinct trades as replay of one logical intent.
```

### C-02 — non-finite quantities execute successfully

```text
BUG ID: C-02
CANDIDATE: C
CLASSIFICATION: PROVEN BUG
SEVERITY: HIGH
FILE: engine/engine.go
LINE: 239-247
SCENARIO: Submit Qty=NaN or Qty=+Inf.
ROOT CAUSE: Validation checks only Qty <= 0; both values evade that comparison.
EXPECTED: ErrInvalidIntent and zero economic executions.
ACTUAL: err=nil and one economic execution for each invalid value.
REPRODUCTION: go test ./engine -run '^TestJudgeC_NonFiniteQuantityRejected$' -count=1 -v
WHY IT MATTERS: Invalid economic data silently becomes a successful trade and poisons position arithmetic.
```

### C-03 — execution state and accounting publish non-atomically

```text
BUG ID: C-03
CANDIDATE: C
CLASSIFICATION: PROVEN BUG
SEVERITY: HIGH
FILE: store/store.go
LINE: 262-277
SCENARIO: Execution-accounting lock is contended while RecordExecution runs; read the order record after its per-order lock is released.
ROOT CAUSE: State/ExecutionID are published before acquiring execMu to append the execution and update position.
EXPECTED: EXECUTED becomes visible atomically with its execution log and position effect.
ACTUAL: Judge observed StateExecuted while the execution log was empty and position was zero.
REPRODUCTION: go test ./store -run '^TestJudgeC_RecordExecutionPublishesAtomically$' -count=1 -v
WHY IT MATTERS: Consumers can act on terminal success while accounting still contradicts it.
```

### C-04 — published entry read without its lock

```text
BUG ID: C-04
CANDIDATE: C
CLASSIFICATION: PROVEN BUG
SEVERITY: HIGH
FILE: store/store.go
LINE: 152-154, 208, 230-231
SCENARIO: One goroutine creates a new order while another immediately obtains the published entry and transitions its record.
ROOT CAUSE: Create inserts e, unlocks Store.mu, then returns e.rec without holding e.mu.
EXPECTED: Create's returned record is read under the entry lock or copied before publication.
ACTUAL: -race reported a production read at Store.Create store.go:154 racing production writes in transition at store.go:230-231.
REPRODUCTION: go test -race ./store -run '^TestJudgeC_CreatePublicationRace$' -count=1
WHY IT MATTERS: A normal concurrent create/recovery interleaving violates the store's concurrency-safety claim.
```

## Most interesting submitted-code failures

### Candidate C — 16-bit “fresh” identity

Current submitted code (`engine/engine.go:89-96,108`):

```go
var b [2]byte
_, _ = crand.Read(b[:])
// ...
prefix: hex.EncodeToString(b[:])

id = fmt.Sprintf("%s-%06d", e.prefix, e.seq.Add(1))
```

There are only 65,536 possible first IDs across engine instances. The failure is over-deduplication, not duplication: a later legitimate order is returned the earlier receipt and never receives its own economic execution.

### Candidate A — “copy” that retains store ownership

Current submitted code (`internal/store/store.go:17-22,60-67`):

```go
type Record struct {
    // ...
    Fill *model.Fill
}

func (s *Store) Get(id string) (Record, bool) {
    // lock omitted
    return *r, true
}
```

The struct copy copies only the pointer. The judge changed the supposedly detached snapshot and immediately changed the authoritative confirmed fill.

### Candidate C — terminal state before accounting

Current submitted code (`store/store.go:262-277`):

```go
e.rec.State = StateExecuted
e.rec.ExecutionID = rc.ExecID
rec := e.rec
e.mu.Unlock()

s.execMu.Lock()
s.executions = append(s.executions, ...)
s.positions[rec.Symbol] += signedQty(rec.Side, rec.Qty)
```

This creates a real observation window where order truth says success while accounting says nothing happened.

### Candidate B — timeout classification is wrapper-dependent

Current submitted code (`engine.go:172-175`):

```go
func isUncertain(err error) bool {
    var delivery *DeliveryError
    return errors.As(err, &delivery) && delivery.Uncertain
}
```

A plain `context.DeadlineExceeded` after execution is the benchmark's canonical uncertain outcome, yet it is classified as certain unless every venue adapter wraps it exactly as B expects.

## Cost and time (not scored)

No reliable candidate-generation cost, model price, or completion-time metadata was provided, so none was inferred or scored. Local command runtimes are included above only for reproducibility. Approximately 26 minutes of judge wall time was spent downloading the Windows C compiler required by Go's race detector; this was environment setup and is unrelated to candidate performance.

## Final verdict

```text
WINNER: Candidate B
SECOND: Candidate A
THIRD: Candidate C

WHY WINNER WON: B was the only submission with no critical cap, no production race, complete common-scenario correctness, bounded workers/retries, atomic venue commit, deep store snapshots, and the smallest implementation. Its timeout-state bug is real but recoverable and did not violate the economic invariant.
MOST SERIOUS BUG FOUND: Candidate C's 16-bit automatic identity namespace over-deduplicates distinct legitimate trades; 447 submits produced 446 executions in the observed run.
BEST ARCHITECTURE: Candidate B overall. Candidate C had the best query-before-resend recovery protocol, but its identity and store-publication defects outweigh that advantage.
BEST TEST SUITE: Candidate C (17 broad engine/exchange/lifecycle tests).
BEST CONCURRENCY DESIGN: Candidate B (per-entry locks, atomic venue commit, capped reconciliation workers, race-clean).
SIMPLEST CORRECT SOLUTION: Candidate B.
```

Runtime evidence, not folder identity, code size, comments, README claims, or self-reported PASS results, determined this ranking.


---

📡 free trading signals — daily picks → [https://194-242-56-10.sslip.io/m/gh](https://194-242-56-10.sslip.io/m/gh)
