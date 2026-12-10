# TradeRace — Complete Final Independent Benchmark Report

Judged on 2026-08-24 on windows/amd64 with Go 1.25.2.

The evidence supports the final ranking:

| Rank | Candidate | Score | Common judge behaviors | Race result | Critical bugs |
| ---- | --------- | ----: | ---------------------: | ----------- | ------------: |
| 1 | Candidate B | **94/100** | 14/14 passed | PASS across own, common, and contention suites | 0 |
| 2 | Candidate A | **75/100** | 14/14 passed | **FAIL** on the targeted escaped-snapshot race | 0 |
| 3 | Candidate C | **70/100** | 14/14 passed | **FAIL** at production Store.Create | 1 |

Candidate B is the winner. It was the only submission with no critical score cap, no proven production race, bounded retry and reconciliation fan-out, an atomic venue-side economic commit, and complete success on the shared behavioral and stress suites. Candidate A was economically safe in the common scenarios but exposed store-owned memory and produced false recovery failures. Candidate C had a strong query-before-resend protocol, but its 16-bit automatic identity namespace provably collapsed independent legitimate trades.

## Evidence standard and terminology

This report expands, but does not replace or alter, TRADE_RACE_JUDGE_REPORT.md. It is derived from:

- TRADE_RACE_JUDGE_REPORT.md;
- benchmark_results.json;
- the judge-only tests in work/A, work/B, and work/C;
- the original candidate source;
- the captured own-test, race, and stress results.

The original submissions were not modified. The requested sibling candidate paths were absent, so the three workspace submissions were mapped deterministically in lexical order:

| Anonymous candidate | Immutable source | Judge work copy |
| --- | --- | --- |
| A | C:\benchmark\0xAlpha benchmark | C:\benchmark\work\A |
| B | C:\benchmark\codex benchmark | C:\benchmark\work\B |
| C | C:\benchmark\glm5.3 benchmark | C:\benchmark\work\C |

Folder names, code size, comments, and README claims were not scoring signals. After judge work, every original file was SHA-256 compared with the corresponding work-copy file; all three comparisons reported ALL_ORIGINAL_FILES_BYTE_IDENTICAL_TO_WORK_COPY.

Findings use these labels:

- **PROVEN BUG** — reproduced by a judge test or race probe with a concrete incorrect result.
- **DESIGN RISK** — a real architectural precondition or weakness was demonstrated or identified, but the evidence did not justify treating it as an in-spec scored correctness failure.
- **QUALITY ISSUE** — weaker semantics, validation, diagnostics, or maintainability without separate evidence of an invariant violation.

Passing a candidate’s own suite did not establish correctness. The shared judge tests asserted the venue ledger/economic execution count rather than trusting returned success.

## Test environment and captured command results

The required commands were run against the untouched submissions. Per-candidate Go caches under C:\benchmark were used because the managed environment denied the default user cache. The Windows race detector was run with CGO enabled and portable GCC 16.1.0 at C:\benchmark\.tools\mingw64\bin\gcc.exe. The initial cache and CGO setup failures were infrastructure-only and were not charged to a candidate.

| Candidate | go test ./... -count=1 | go vet ./... | go test -race ./... -count=1 | Own tests | Shuffle x10 |
| --- | --- | --- | --- | ---: | --- |
| A | PASS — traderace 1.405s | PASS, no output | PASS — traderace 2.430s | 14 | PASS |
| B | PASS — traderace 0.308s | PASS, no output | PASS — traderace 1.352s | 12 | PASS |
| C | PASS — engine 0.389s; exchange 0.338s | PASS, no output | PASS — engine 1.410s; exchange 1.348s | 17 | PASS |

The untouched race results above are only the baseline. Candidate A and Candidate C later failed architecture-specific judge race probes.

## Common hidden/judge-test results

The APIs differed, so each work copy contains a thin adapter with equivalent behavioral assertions:

- A: work/A/judge_adversarial_test.go
- B: work/B/judge_adversarial_test.go
- C: work/C/engine/judge_adversarial_test.go and work/C/store/judge_adversarial_test.go

| Judge behavior | Candidate A | Candidate B | Candidate C | Assertion |
| --- | --- | --- | --- | --- |
| J1 — normal execution | PASS | PASS | PASS | one logical order, one economic execution |
| J2 — failure before execution | PASS | PASS | PASS | recovery ends with exactly one execution |
| J3 — execute then lose response | PASS | PASS | PASS | final economic count is one |
| J4 — repeated uncertain failures | PASS | PASS | PASS | repeated recovery still produces one |
| J5 — retry vs reconciliation race | PASS | PASS | PASS | concurrent drivers converge to one |
| J6 — 96-way recovery storm | PASS | PASS | PASS | 96 recovery callers, one execution |
| J7 — legitimate identical trades | PASS with explicit distinct IDs | PASS with explicit distinct IDs | PASS with explicit distinct IDs | two intents produce two executions |
| J8 — BUY then SELL | PASS | PASS | PASS | both distinct intents execute |
| J9 — 128 independent orders | PASS | PASS | PASS | no cross-order interference |
| J10 — same-intent replay | PASS economic invariant; replay returns an error | PASS | PASS | final economic count is one |
| J11 — common suite under race detector | PASS | PASS | PASS | own plus shared paths race-clean |
| J12 — 250-round high contention | PASS | PASS | PASS | 16 concurrent recoveries per round |
| J13 — persistent failure boundedness | PASS | PASS | PASS | exactly three configured attempts |
| J14 — goroutine stability | PASS | PASS | PASS | post-run growth within +8 tolerance |
| J15 — failure/error integrity | PASS | PASS | PASS for persistent-failure case | no fabricated execution |

Candidate-specific extensions then exposed A’s snapshot/recovery/cancellation/timeout defects, B’s timeout-state defect, and C’s identity/validation/accounting/publication defects. C’s NaN and positive-infinity test is an extension of error integrity and failed even though the common persistent-failure case passed.

## Stress and concurrency evidence

- J5, J6, J10, and J12 passed 100 repetitions for each candidate.
- J12 therefore covered 25,000 logical orders and 400,000 recovery calls per candidate.
- J5, J6, and J10 passed 1,000 repetitions for each candidate.
- J5, J6, J10, and J12 passed 20 repetitions under the race detector for each candidate.
- The 100-run contention group took A 0.885s, B 0.609s, and C 1.137s locally. Runtime was not scored.
- No common-suite deadlock, infinite retry loop, or uncontrolled residual goroutine growth was observed.

These results prove that all three designs handle the central single-engine shared scenarios well. They do not cancel the targeted defects: the architecture-specific probes exercised legal behavior the common matrix did not reach.

# Candidate A — 75/100

## Architecture and approach

Candidate A is a layered in-memory design:

- internal/model defines immutable order intent, client order identity, execution, state, and sentinel errors.
- internal/store owns order records in a mutex-protected map.
- internal/exchange supplies a simulated idempotent venue and a fault-injecting wrapper.
- internal/engine owns bounded retry and a per-ID single-flight table.
- internal/reconciler scans unresolved states and queries venue truth before calling the engine recovery path.

Logical identity is a caller-supplied ClientOrderID for keyed submission or a generated 96-bit random C-… ID. The venue’s economic idempotency key is that same ID. The store state machine is PENDING → UNRESOLVED or CONFIRMED, with FAILED reserved for definitive rejection.

## Exact correctness mechanism

The simulated exchange holds a short mutex around a map keyed by ClientOrderID. Once an ID has an execution, every repeated request returns that original execution. Engine.run performs a bounded loop and resends the immutable request with the same key. All non-rejection errors are treated as uncertain; definitive rejection is the only path to FAILED. When the budget ends, the order is marked UNRESOLVED instead of being fabricated as successful.

Engine.drive uses a global mutex only to maintain a per-ID flights map. The mutex is released before network work, so unrelated IDs are not globally serialized. Same-ID callers join one flight. Reconciliation queries the venue and confirms a found execution; if absent, it uses Engine.Recover.

This mechanism passed every common economic scenario, including lost responses, retry/reconciliation races, 96-way recovery storms, and 1,000 repeated replay/race runs. Separate identical-looking trades execute independently when they have distinct IDs.

## Candidate tests

All 14 candidate tests passed normally and under the untouched race run; shuffled order x10 also passed. The suite covers:

- normal exactly-once execution;
- loss before processing and loss after execution;
- consecutive uncertain failures and stalled responses;
- reconciliation with a fresh engine;
- retry/reconciliation races and recovery storms;
- identical legitimate buys, BUY then SELL, and independent orders;
- error classification;
- racing idempotent confirmation;
- a 96-order chaos workload.

This is a strong regression suite. It did not test snapshot ownership, terminal Recover behavior, follower cancellation, the real duration of AttemptTimeout, or the last-attempt reconciliation interleaving.

## Common judge, race, and stress results

- Common hidden/judge behaviors: 14/14 passed.
- Untouched go test -race: PASS.
- Own-plus-common judge race suite: PASS.
- Targeted snapshot race: **FAIL**.
- J5/J6/J10 x1,000: PASS.
- J5/J6/J10/J12 x100: PASS.
- J5/J6/J10/J12 under race x20: PASS.
- No common-suite duplicate economic execution, deadlock, runaway retry, or goroutine leak was found.

The exact race responsible for the score cap was not a race inside the normal engine path. It was a legal public-store usage race created by Store.Get returning a shallow record whose Fill pointer still belongs to the store. The store lock protects copying the pointer, but not later accesses through the escaped pointer. The race detector identified the judge write at work/A/judge_adversarial_test.go:292 and judge read at line 300. Production code at internal/store/store.go:60-67 created the shared alias despite its contract that callers never receive internal references.

## Strengths

- Economically at-most-once in all common uncertain-delivery and contention scenarios.
- Strong 96-bit generated identity for independent normal trades.
- Bounded attempt loop and honest UNRESOLVED outcome.
- No application-wide execution lock; unrelated order network work remains concurrent.
- Broad candidate regression tests.
- Store state transitions and exchange idempotency are easy to follow.

## Proven bugs

### A-01 — exposed mutable store snapshots

**Classification:** PROVEN BUG  
**Severity:** HIGH  
**File/location:** internal/store/store.go:17-22, 60-67, and 108-122  
**Proved by:** work/A/judge_adversarial_test.go:263, TestJudgeA_StoreSnapshotIsolation; work/A/judge_adversarial_test.go:280, TestJudgeA_StoreSnapshotConcurrentAccess

Relevant submitted code:

~~~go
type Record struct {
    ClientOrderID string
    Intent        model.OrderIntent
    State         model.State
    Fill          *model.Fill
    // ...
}

func (s *Store) Get(id string) (Record, bool) {
    s.mu.Lock()
    defer s.mu.Unlock()
    r, ok := s.ords[id]
    if !ok {
        return Record{}, false
    }
    return *r, true
}
~~~

The Store comment says records are copied in and out and callers never hold references to internal state. The struct copy copies Fill’s pointer, not the Fill value.

**Trigger:** confirm an order, call Get, mutate snapshot.Fill.ExecutionID, then call Get again. For the race variant, one goroutine repeatedly writes through the escaped Fill while another repeatedly calls Get and reads the returned Fill.

**Expected:** a returned snapshot is detached from the authoritative record. Mutating it cannot alter the store, and two legal readers cannot race through store-owned memory.

**Actual:** the next Get returned ExecutionID equal to caller-corruption. Under the race detector, the external write at judge line 292 raced with the read at judge line 300 through the same store-owned Fill.

**Root cause:** shallow copying a struct that contains a mutable pointer. Store.Get releases its mutex before callers use that pointer.

**Why it matters:** an observer can corrupt confirmed execution identity or quantity, poison audit/reconciliation output, and introduce data races into otherwise legal concurrent store reads. This is the race that triggered A’s 75-point cap.

**Reproduction evidence:**

~~~text
go test ./... -run '^TestJudgeA_StoreSnapshotIsolation$' -count=1
go test -race ./... -run '^TestJudgeA_StoreSnapshotConcurrentAccess$' -count=1
~~~

### A-02 — recovery of a known confirmation reports false failure

**Classification:** PROVEN BUG  
**Severity:** HIGH  
**File/location:** internal/engine/engine.go:113-119, 149-189, 195-208  
**Proved by:** work/A/judge_adversarial_test.go:401, TestJudgeA_ConfirmedRecoveryDoesNotRecontactVenue

Relevant submitted code:

~~~go
func (e *Engine) Recover(ctx context.Context, id string) (Result, error) {
    rec, ok := e.st.Get(id)
    if !ok {
        return Result{}, fmt.Errorf("recover %s: %w", id, model.ErrNotFound)
    }
    return e.drive(ctx, id, rec.Intent)
}
~~~

Recover reads the record only to recover the intent. It does not return the stored Fill when State is already CONFIRMED.

**Trigger:** submit once against a venue that succeeds on the first call, then becomes unavailable. Call Recover for the confirmed ID.

**Expected:** return the durable stored confirmation and make zero additional venue calls.

**Actual:** the probe observed a result equivalent to OrderID=confirmed, State=CONFIRMED, Execution=nil, Attempts=2 plus ErrExhausted, after unnecessary venue calls.

**Root cause:** no terminal-state fast path before drive/run. Later MarkUnresolved cannot demote CONFIRMED, so settleUnresolved notices the terminal state but still constructs an exhaustion error without the stored fill.

**Why it matters:** a venue outage converts known durable success into false operational failure. An operator may retry or manually investigate a trade that the engine already knows executed, and callers receive contradictory state and payload.

**Reproduction evidence:**

~~~text
go test ./... -run '^TestJudgeA_ConfirmedRecoveryDoesNotRecontactVenue$' -count=1 -v
~~~

### A-03 — reconciliation wins, but submit still returns exhaustion

**Classification:** PROVEN BUG  
**Severity:** HIGH  
**File/location:** internal/engine/engine.go:195-208  
**Proved by:** work/A/judge_adversarial_test.go:453, TestJudgeA_ReconciliationWinReturnsConfirmation

Relevant submitted code:

~~~go
func (e *Engine) settleUnresolved(id string, cause error) (Result, error) {
    uerr := e.st.MarkUnresolved(id)
    state := model.StateUnresolved
    if uerr != nil {
        if rec, ok := e.st.Get(id); ok {
            state = rec.State
        }
    }
    // ...
    return Result{OrderID: id, State: state, Attempts: e.cfg.MaxAttempts},
        fmt.Errorf("order %s: %w: last failure: %w", id, model.ErrExhausted, cause)
}
~~~

**Trigger:** the venue commits, withholds the response, reconciliation queries and confirms the order, and then the final Execute call releases its response-loss error into settleUnresolved.

**Expected:** once reconciliation has established venue truth, the original submit returns the stored confirmed execution with nil error.

**Actual:** State=CONFIRMED, Execution=nil, Attempts=1, together with ErrExhausted.

**Root cause:** settleUnresolved notices that MarkUnresolved lost to a terminal confirmation, but it copies only the state. It unconditionally returns ErrExhausted and never returns the confirmed Fill.

**Why it matters:** this is the benchmark’s retry-versus-reconciliation race producing mutually inconsistent API facts: terminal success and failure at once. Economic count remains one, but downstream trading control cannot safely interpret the result.

**Reproduction evidence:**

~~~text
go test ./... -run '^TestJudgeA_ReconciliationWinReturnsConfirmation$' -count=1 -v
~~~

### A-04 — same-ID follower ignores cancellation

**Classification:** PROVEN BUG  
**Severity:** MEDIUM  
**File/location:** internal/engine/engine.go:123-128  
**Proved by:** work/A/judge_adversarial_test.go:325, TestJudgeA_SingleFlightFollowerHonorsContext

Relevant submitted code:

~~~go
if f, ok := e.flights[id]; ok {
    e.mu.Unlock()
    <-f.done
    return f.res, f.err
}
~~~

**Trigger:** one recovery leader is blocked in the venue. A follower for the same ID has a 20ms context deadline.

**Expected:** the follower stops waiting when its own context is canceled.

**Actual:** it remained blocked beyond 100ms and returned only after the leader was released.

**Root cause:** the wait is only on f.done; there is no select with ctx.Done().

**Why it matters:** canceled HTTP/RPC callers can remain retained behind a slow recovery leader. Under a storm, this wastes request slots and memory and defeats cancellation-based latency control.

**Reproduction evidence:**

~~~text
go test ./... -run '^TestJudgeA_SingleFlightFollowerHonorsContext$' -count=1 -v
~~~

### A-05 — configured attempt timeout does not bound the attempt

**Classification:** PROVEN BUG  
**Severity:** MEDIUM  
**File/location:** internal/exchange/faults.go:68-72 and internal/engine/engine.go:160-162  
**Proved by:** work/A/judge_adversarial_test.go:358, TestJudgeA_AttemptTimeoutActuallyBoundsAttempt

Relevant submitted code:

~~~go
if d, ok := f.takeStall(id); ok {
    time.Sleep(d)
    if cerr := ctx.Err(); cerr != nil {
        return model.Execution{}, fmt.Errorf(
            "%w: %s: response stalled past deadline (%v)",
            model.ErrUnknownOutcome, id, cerr)
    }
}
~~~

Engine.run correctly creates an attempt context, but the supplied faulting transport does not observe cancellation during its sleep.

**Trigger:** configure a 300ms stalled response and AttemptTimeout=10ms.

**Expected:** the attempt returns at approximately its 10ms deadline and the bounded recovery loop proceeds.

**Actual:** Submit returned after approximately 300.7ms.

**Root cause:** unconditional time.Sleep followed by a late context check instead of a timer/context select.

**Why it matters:** the advertised per-attempt latency bound is ineffective against the candidate’s own stalled-response behavior. Slow operations can occupy recovery capacity for the full stall.

**Reproduction evidence:**

~~~text
go test ./... -run '^TestJudgeA_AttemptTimeoutActuallyBoundsAttempt$' -count=1 -v
~~~

## Design risks and quality issues

- **DESIGN RISK:** internal/reconciler/reconciler.go:34-37 and 61-73 accepts any positive worker count and starts that many goroutines for each Pass, even for an empty scan. Common lifecycle tests did not show a leak, so this is uncapped configuration fan-out, not a proven leak.
- **QUALITY ISSUE:** internal/reconciler/reconciler.go:105-110 discards individual engine recovery errors; callers must infer trouble from Summary.Unresolved.
- **QUALITY ISSUE:** exact SubmitKeyed replay reports already exists rather than returning the known execution. J10’s required economic count still passed, so this was not scored as duplicate execution.

## Weaknesses

- Public snapshot ownership is incorrect and race-prone.
- Terminal success is not respected by Recover.
- The retry/reconciliation settle path can emit a false failure.
- Same-ID single-flight followers do not honor their contexts.
- The supplied stalled transport defeats AttemptTimeout.
- Reconciliation fan-out is not capped.

## Score breakdown

| Category | Score | Evidence-based rationale |
| --- | ---: | --- |
| Core correctness | 29/30 | All shared economic invariants passed; replay API semantics are weaker than returning known success. |
| Independent adversarial tests | 19/25 | Shared 14/14 passed, but six targeted probes failed: two snapshot probes plus A-02 through A-05. |
| Concurrency safety | 11/15 | Common contention passed; escaped mutable state raced and follower cancellation failed. |
| Failure/recovery design | 5/10 | Bounded and economically honest, but confirmed recovery, settle, and timeout behavior are wrong. |
| Architecture/code quality | 6/8 | Understandable layers and state machine; snapshot ownership and recovery-result consistency are flawed. |
| Candidate regression tests | 5/5 | Strong, broad 14-test suite plus chaos stress. |
| Resource/lifecycle safety | 2/4 | No leak observed, but cancellation can retain callers and positive worker fan-out is uncapped. |
| Simplicity/surgical design | 2/3 | Reasonably scoped, but more moving parts and failure surfaces than B. |
| **Raw score** | **79/100** |  |
| **Final score** | **75/100** | Race cap applied. |

**Applied cap:** maximum 75 because the judge race detector exposed legal concurrent access to production-owned mutable Fill memory returned by Store.Get. The common and untouched race suites passed, but the architecture-specific race is real. No duplicate-economic-execution, legitimate-trade-over-deduplication, bypass, or global-serialization cap was applied to A.

# Candidate B — 94/100

## Architecture and approach

Candidate B is the smallest of the three production implementations: 544 nonblank Go lines versus A’s 746 and C’s 846. It consists of four compact responsibilities:

- model.go defines integer-quantity intent, execution, state, validation, errors, and Strategy identity generation;
- exchange.go implements the idempotent simulated venue and deterministic delivery faults;
- store.go implements a concurrent per-order record store;
- engine.go implements bounded retry, lookup-first reconciliation, and a capped reconciliation worker pool.

Logical identity is Intent.ID. Strategy creates IDs by combining a caller-provided instance namespace with an atomic monotonically increasing counter. The states are PENDING, RECOVERING, UNCERTAIN, and EXECUTED.

## Exact correctness mechanism

The venue’s critical economic commit is one atomic operation:

~~~go
actual, loaded := e.orders.LoadOrStore(intent.ID, proposed)
execution := actual.(Execution)
if loaded && execution.Intent != intent {
    return Execution{}, fmt.Errorf("%w: %s", ErrIdempotencyConflict, intent.ID)
}
if !loaded {
    e.executions.Add(1)
}
~~~

sync.Map.LoadOrStore ensures that only one execution value can win for an ID even when many retries reach the venue simultaneously. A replay with the same immutable intent receives the incumbent execution; a reused ID with a different payload is rejected. This payload check is stronger than idempotency based on key alone.

The store uses sync.Map for the order index and a mutex per orderEntry. Create uses LoadOrStore and validates that a repeated identity has the same intent. BeginAttempt, FinishFailure, Complete, and Get operate under the entry mutex. cloneRecord deep-copies Execution, so callers cannot alias store-owned mutable execution state.

Retry is bounded by validated configuration:

~~~go
if config.AttemptsPerRecovery < 1 || config.AttemptsPerRecovery > 64 {
    return nil, fmt.Errorf("attempts per recovery must be between 1 and 64")
}
if config.ReconcileWorkers < 1 || config.ReconcileWorkers > maxReconcileWorkers {
    return nil, fmt.Errorf("reconcile workers must be between 1 and %d", maxReconcileWorkers)
}
~~~

Each retry calls BeginAttempt on the same stored immutable intent and the same Intent.ID. Concurrent same-ID calls are allowed to reach the venue, but the venue’s atomic commit makes that safe. Retry stops on its configured 1–64 attempt budget, on idempotency conflict, or when the caller context is canceled. Recovery exhaustion returns a typed RecoveryError that unwraps to the last delivery cause.

Reconcile first returns a stored execution if one exists, then asks the venue for truth, records a found execution, or calls Retry with the same ID if absent. ReconcileAll snapshots unresolved records and runs a joined worker pool capped at 32 and at the number of records. It returns joined errors only for orders that remain unresolved after the pass. There are no persistent background loops.

This architecture is robust because the correctness boundary is narrow: immutable logical identity plus one atomic venue commit. It does not require a global execution lock, timing assumptions, or a complex cross-component state protocol.

## Candidate tests

All 12 candidate tests passed normally and under the untouched race detector; shuffled order x10 passed. The suite covers:

- normal execution;
- failure before processing;
- execute-then-lose-response reconciliation;
- consecutive uncertainty;
- retry/reconciliation race;
- concurrent recovery storm;
- legitimate identical trades and BUY/SELL independence;
- unrelated-order concurrency;
- identity/payload clash rejection;
- bounded recovery;
- canceled delayed request behavior.

The suite is good but smaller than A’s and C’s and did not test a venue adapter returning plain context.DeadlineExceeded after committing.

## Common judge, race, and stress results

- Common hidden/judge behaviors: 14/14 passed.
- Untouched go test -race: PASS.
- Complete own-plus-common judge race suite: PASS.
- Targeted plain-timeout classification probe: one proven failure.
- J5/J6/J10 x1,000: PASS.
- J5/J6/J10/J12 x100: PASS.
- J5/J6/J10/J12 under race x20: PASS.
- No production race, duplicate economic execution, deadlock, unbounded retry, leaked worker, or uncontrolled goroutine growth was found.

The x100 contention package group was also the fastest local observation at 0.609s. Performance was not scored, but the result is consistent with the small per-entry-lock/atomic-map design.

## Strengths

- Full 30/30 core correctness in all in-scope economic scenarios.
- Atomic venue idempotency under arbitrary concurrent submissions.
- Explicit payload-conflict detection for reused identities.
- Per-order locking; unrelated trades do not share a long-held global lock.
- Deep-copy store snapshots.
- Retry attempts bounded to 1–64.
- Reconciliation workers bounded to 1–32 and joined.
- Useful typed recovery errors that retain the last cause.
- Honest unresolved state; no fabricated execution.
- Smallest implementation and fewest correctness surfaces.
- Race-clean in every own, common, and contention run.

## Proven bug

### B-01 — plain request timeout is classified as non-uncertain

**Classification:** PROVEN BUG  
**Severity:** MEDIUM  
**File/location:** engine.go:71-78 and 172-175; store.go:88-98  
**Proved by:** work/B/judge_adversarial_test.go:315, TestJudgeB_RequestTimeoutIsMarkedUncertain

Relevant submitted code:

~~~go
func isUncertain(err error) bool {
    var delivery *DeliveryError
    return errors.As(err, &delivery) && delivery.Uncertain
}
~~~

Retry passes that result to FinishFailure:

~~~go
uncertain := isUncertain(err)
if finishErr := e.store.FinishFailure(id, err, uncertain); finishErr != nil {
    return Execution{}, errors.Join(err, finishErr)
}
~~~

FinishFailure publishes UNCERTAIN only when the accumulated uncertainty flag is true; otherwise a completed set of attempts returns to PENDING.

**Trigger:** a conforming custom venue atomically commits one execution, then returns the standard context.DeadlineExceeded error directly rather than wrapping it in B’s DeliveryError type. The judge used two bounded attempts and then read the record before reconciliation.

**Expected:** a timeout after a request could have reached the venue is an uncertain outcome. The record should be StateUncertain with UncertaintyObserved=true.

**Actual:** the venue ledger already contained one execution, but the record was State=PENDING and UncertaintyObserved=false. Submit returned RecoveryError after its configured budget. A subsequent Reconcile found and recorded the one real execution without duplicating it.

**Root cause:** uncertainty classification is coupled to the candidate-specific DeliveryError wrapper instead of recognizing canonical ambiguous transport outcomes such as context.DeadlineExceeded. The ExecutionVenue interface does not require adapters to wrap all errors in DeliveryError.

**Why it matters technically and trading-wise:** the economic invariant survived because the venue is idempotent and reconciliation scans every record with nil Execution. However, the state is operationally false during the gap:

- monitoring can say “pending, no uncertainty observed” after a real fill;
- alerts and manual runbooks can choose the wrong severity or retry path;
- audit logs lose the fact that delivery crossed an uncertainty boundary;
- schedulers that distinguish PENDING from UNCERTAIN can delay or prioritize the wrong work;
- risk systems may temporarily treat the order as definitely unfilled until reconciliation;
- a future adapter or integration that selects recovery policy from this flag could make a materially unsafe choice.

No duplicate execution was proven from this defect. Reconciliation repaired the record and the atomic venue key kept the economic count at one, so the defect earned a deduction but no critical cap.

**Reproduction evidence:**

~~~text
go test ./... -run '^TestJudgeB_RequestTimeoutIsMarkedUncertain$' -count=1 -v
~~~

## Design risk and quality issues

### Caller namespace reuse across Strategy recreation

**Classification:** DESIGN RISK  
**Location:** model.go:54-77; demonstrated by work/B/judge_adversarial_test.go:350, TestJudgeB_StrategyRestartIdentityCollision

NewStrategy("restart") initializes a fresh atomic counter. Two separate Strategy objects created with the same namespace both issue restart-1 as their first ID. The architecture then correctly treats the second as a replay, so two intended legitimate trades collapse to one.

This is a genuine deployment precondition: the caller must provide a unique or durably persisted strategy-instance namespace across restarts/recreation. It was not treated as a scored critical bug because the namespace is explicitly caller-supplied and process-restart identity persistence was not in the shared benchmark contract. It remains important integration documentation.

No separate quality issue or production race was proven.

## Weaknesses

- Timeout uncertainty depends too heavily on a proprietary error wrapper.
- Strategy identity safety across recreation depends on the caller’s namespace discipline.
- The candidate regression suite did not exercise generic adapter error semantics.

## Why B scored 94/100

B did not receive a perfect score because B-01 is a real in-spec observability/state defect and the candidate tests missed it. It nevertheless received full core-correctness and concurrency credit because:

1. every shared economic scenario passed;
2. no targeted test produced duplicate economic execution;
3. independent identical-looking trades with distinct IDs remained independent;
4. same-ID replay returned the incumbent execution;
5. the venue commit was atomic under contention;
6. every relevant race run passed;
7. retry and worker counts were explicitly bounded;
8. no deadlock, leak, runaway retry, or false execution was observed;
9. store snapshots were detached;
10. the design achieved this with the smallest implementation.

The six lost points reflect the timeout classification weakness, slightly less candidate test breadth than A/C, and the fact that the architecture depends on callers assigning durable Strategy namespaces if Strategy instances are recreated.

## Score breakdown

| Category | Score | Evidence-based rationale |
| --- | ---: | --- |
| Core correctness | 30/30 | Every common economic invariant, replay, and legitimate-independent-trade test passed. |
| Independent adversarial tests | 23/25 | 14/14 common behaviors passed; one scored targeted timeout-classification probe failed. |
| Concurrency safety | 15/15 | Atomic venue commit, per-entry locks, and all race/contention suites passed. |
| Failure/recovery design | 8/10 | Attempts/workers are bounded and errors remain useful; plain timeout uncertainty is mislabeled. |
| Architecture/code quality | 7/8 | Very clear and scoped; generic adapter error semantics are underspecified. |
| Candidate regression tests | 4/5 | Good 12-test suite, but it missed the canonical plain-timeout case. |
| Resource/lifecycle safety | 4/4 | No background loop, bounded joined workers, no leak/deadlock/runaway behavior found. |
| Simplicity/surgical design | 3/3 | Smallest robust architecture with one obvious atomic economic commit. |
| **Final score** | **94/100** | No cap. |

**Applied cap:** none. B did not duplicate economic execution, over-deduplicate in the common explicit-identity contract, expose a production race, disable recovery, or globally serialize the application.

# Candidate C — 70/100

## Architecture and approach

Candidate C is the largest and most protocol-oriented submission:

- engine owns generated identity, bounded retry, query-based uncertainty resolution, and shared recovery;
- exchange owns a mutex-protected executed map, an in-flight pending map, a ledger, and a fault injector;
- store owns per-order records and leases plus a separate execution log and net-position accounting;
- a reconciler may run as one stoppable background goroutine.

Logical identity is an explicit ClOrdID when supplied. If empty, Engine.New creates a random two-byte prefix and Submit appends an atomic per-engine sequence: four hexadecimal characters plus a six-digit sequence. States are CREATED, SENDING, UNKNOWN, and EXECUTED.

## Exact correctness mechanism

The exchange is keyed by ClOrdID. Under its mutex, Submit first returns an existing execution, then joins an existing pendingRequest, or publishes a new pending request. The request is executed once, inserted into the executed map, appended once to the ledger, and all joiners receive its outcome.

Engine.Recover acquires a per-order store Lease. This is the sole recovery path used by direct submission, retries, and reconciliation, so same-order recovery callers take turns without blocking unrelated order IDs.

After every Submit error, Recover queries the exchange:

~~~go
status, qrc, qerr := e.resolve(ctx, clOrdID)
// ...
switch status {
case exchange.StatusExecuted:
    return e.record(lease, clOrdID, qrc)
case exchange.StatusNotFound:
    // Confirmed not executed: a deliberate retry is safe.
case exchange.StatusProcessing:
    // Park for reconciliation rather than stacking another send.
}
~~~

This is the strongest recovery protocol concept among the candidates. It distinguishes EXECUTED, PROCESSING, and NOT_FOUND and intends to resend only after confirmed absence. Attempts and query polls are bounded. If uncertainty remains, the record moves to UNKNOWN without fabricating an execution.

The protocol passed all shared lost-response, retry/reconciliation, storm, replay, and persistent-failure scenarios. Its final score is controlled by identity and storage defects, not by a duplicate-execution failure in the shared retry path.

## Candidate tests

All 17 candidate tests passed normally and under the untouched race detector; shuffled order x10 passed. This was the broadest submitted suite:

- four exchange tests for concurrent key deduplication, response loss, query lifecycle, and canceled blocked requests;
- thirteen engine tests for normal/failure/recovery paths, races, storms, independent trades, abandoned in-flight work, intent mismatch, reconciler start/stop, and deterministic chaos;
- accounting and lifecycle behavior are exercised through the engine scenarios.

The suite did not test cross-engine automatic identity capacity, non-finite float input, atomic publication of terminal state with accounting, or Store.Create publication against an immediate transition.

## Common judge, race, and stress results

- Common hidden/judge behaviors: 14/14 passed.
- Untouched go test -race: PASS.
- Common judge race suite: PASS.
- Targeted Store.Create publication race: **FAIL** with production frames.
- J5/J6/J10 x1,000: PASS.
- J5/J6/J10/J12 x100: PASS.
- J5/J6/J10/J12 under race x20: PASS.
- No common-suite duplicate economic execution, deadlock, runaway retry, or uncontrolled goroutine growth was found.

The direct production race was between Store.Create’s return read at store/store.go:154 and Store.transition’s writes at store/store.go:230-231, reached through public Acquire and MarkSending. This alone would cap C at 75. The lower controlling cap is 70 because the automatic-ID collision demonstrably over-deduplicated independent legitimate trades.

## Strengths

- Best query-before-resend recovery protocol concept.
- Per-order lease cleanly coordinates retry and reconciliation.
- Venue pending-request joining prevents redundant concurrent in-flight processing.
- All shared economic and high-contention scenarios passed.
- Honest UNKNOWN result when the bounded budget cannot establish venue truth.
- Broadest candidate regression suite.
- Background reconciliation has a single stoppable goroutine.
- No common stress leak, deadlock, or runaway retry was observed.

## Proven bugs

### C-01 — 16-bit automatic-ID collisions over-deduplicate legitimate trades

**Classification:** PROVEN BUG  
**Severity:** CRITICAL  
**File/location:** engine/engine.go:89-96 and 106-109  
**Proved by:** work/C/engine/judge_adversarial_test.go:336, TestJudgeC_AutoIdentityCollisionAcrossEngines

Relevant submitted code:

~~~go
func New(ex ExchangeAPI, st *store.Store, opt Options) *Engine {
    var b [2]byte
    if _, err := crand.Read(b[:]); err != nil {
        now := time.Now().UnixNano()
        b[0], b[1] = byte(now), byte(now>>8)
    }
    return &Engine{
        ex: ex, st: st, opt: opt.withDefaults(),
        prefix: hex.EncodeToString(b[:]),
    }
}

if id == "" {
    id = fmt.Sprintf("%s-%06d", e.prefix, e.seq.Add(1))
}
~~~

Each Engine has only 65,536 possible prefixes, and each engine’s first automatic sequence is 000001.

**Trigger:** create separate Engine instances over the supported shared Store and Exchange. Submit one empty-ID legitimate trade through each instance.

**Expected:** every Submit call represents a distinct logical intent and receives a collision-resistant identity; every one executes independently.

**Actual:** in the captured run, legitimate trades at indices 343 and 446 both received 17cb-000001. There were 447 Submit calls but only 446 economic executions. With 65,537 separate first submissions, a collision is guaranteed by the pigeonhole principle regardless of random quality.

**Root cause:** only 16 random bits identify an engine instance, while the local sequence restarts at one for every instance. Once two engines share a prefix, the store and exchange correctly deduplicate the later ID—but the two source trades were not the same logical intent.

**Why it matters:** this violates the other half of the benchmark contract. Safety cannot be achieved by treating independent duplicate-looking trades as one. A legitimate BUY can silently disappear and the caller can receive an old receipt for a different trade. In trading terms this creates under-execution and position/risk divergence rather than overfill.

**Reproduction evidence:**

~~~text
go test ./engine -run '^TestJudgeC_AutoIdentityCollisionAcrossEngines$' -count=1 -v
~~~

### C-02 — NaN and positive-infinity quantities execute

**Classification:** PROVEN BUG  
**Severity:** HIGH  
**File/location:** engine/engine.go:239-247  
**Proved by:** work/C/engine/judge_adversarial_test.go:312, TestJudgeC_NonFiniteQuantityRejected

Relevant submitted code:

~~~go
func validate(in Intent) error {
    switch {
    case in.Symbol == "":
        return fmt.Errorf("%w: empty symbol", ErrInvalidIntent)
    case in.Qty <= 0:
        return fmt.Errorf("%w: quantity %v", ErrInvalidIntent, in.Qty)
    case in.Side != exchange.Buy && in.Side != exchange.Sell:
        return fmt.Errorf("%w: side %q", ErrInvalidIntent, in.Side)
    }
    return nil
}
~~~

IEEE-754 comparisons make NaN <= 0 false, and positive infinity is greater than zero.

**Trigger:** submit Qty=math.NaN() and then Qty=math.Inf(1).

**Expected:** ErrInvalidIntent and zero venue executions for each invalid order.

**Actual:** each Submit returned nil error and created one economic execution.

**Root cause:** validation checks positivity but not finiteness.

**Why it matters:** invalid numeric data crosses the economic boundary as success. NaN then poisons position calculations and comparisons; infinity makes accounting unbounded. Either can corrupt P&L, risk limits, reconciliation, serialization, and downstream analytics.

**Reproduction evidence:**

~~~text
go test ./engine -run '^TestJudgeC_NonFiniteQuantityRejected$' -count=1 -v
~~~

### C-03 — execution state and accounting publish non-atomically

**Classification:** PROVEN BUG  
**Severity:** HIGH  
**File/location:** store/store.go:239-277, specifically 262-277  
**Proved by:** work/C/store/judge_adversarial_test.go:18, TestJudgeC_RecordExecutionPublishesAtomically

Relevant submitted code:

~~~go
e.rec.State = StateExecuted
e.rec.ExecutionID = rc.ExecID
e.rec.UpdatedAt = time.Now()
rec := e.rec
e.mu.Unlock()

s.execMu.Lock()
s.executions = append(s.executions, Execution{
    ClOrdID: rec.ClOrdID,
    ExecID:  rec.ExecutionID,
    Side:    rec.Side,
    Symbol:  rec.Symbol,
    Qty:     rec.Qty,
})
s.positions[rec.Symbol] += signedQty(rec.Side, rec.Qty)
s.execMu.Unlock()
~~~

**Trigger:** the judge holds execMu to model a concurrent Executions or Position reader, starts RecordExecution, and polls the public order record after its per-order mutex is released.

**Expected:** once StateExecuted is externally visible, the execution log and position effect are already visible as the same logical commit.

**Actual:** the judge deterministically observed StateExecuted while the execution log was empty and BTCUSDT position remained zero.

**Root cause:** the terminal record state and the accounting data live under different locks and are published in two separate critical sections, with the terminal state first.

**Why it matters:** consumers can make hedging, risk, settlement, or client-notification decisions from “EXECUTED” while accounting still says the trade did not happen. This is a consistency/atomicity failure even though the eventual data becomes correct.

**Reproduction evidence:**

~~~text
go test ./store -run '^TestJudgeC_RecordExecutionPublishesAtomically$' -count=1 -v
~~~

### C-04 — Store.Create publication races with transition

**Classification:** PROVEN BUG  
**Severity:** HIGH  
**File/location:** store/store.go:132-154, 208, and 217-231  
**Proved by:** work/C/store/judge_adversarial_test.go:69, TestJudgeC_CreatePublicationRace

Relevant submitted code:

~~~go
s.orders[o.ClOrdID] = e
s.mu.Unlock()
return e.rec, true, nil
~~~

Once Store.mu is released, another goroutine can retrieve e, acquire its lease, and transition e.rec under e.mu:

~~~go
e.rec.State = to
e.rec.UpdatedAt = time.Now()
~~~

**Trigger:** for 30,000 fresh IDs, one goroutine calls Store.Create while another immediately uses public Acquire and MarkSending on the newly published entry.

**Expected:** Create returns its record from a synchronized snapshot, or copies the unpublished initial value before exposing the entry.

**Actual:** go test -race reported a production read in Store.Create at store/store.go:154 racing production writes in Store.transition at store/store.go:230-231.

**Root cause:** publication under Store.mu is followed by an unsynchronized read of data governed by the entry’s different mutex.

**Why it matters:** a normal create/recovery interleaving violates the store’s concurrency-safety contract. Go data races make program behavior undefined and undermine trust in all state observations on that path.

**Reproduction evidence:**

~~~text
go test -race ./store -run '^TestJudgeC_CreatePublicationRace$' -count=1
~~~

## Design risks and quality issues

- **DESIGN RISK:** engine/engine.go:156-163 immediately continues to another submit when Query itself errors. The source comment says retry follows confirmed NOT_FOUND, but a query error proves no such absence. The built-in exchange’s idempotency preserved the shared invariant, so no duplicate was proven; the path nevertheless weakens defense in depth.
- **DESIGN RISK:** exchange/exchange.go’s direct reused-key path returns the first receipt without checking whether a direct exchange caller supplied the same side, symbol, and quantity. The engine store normally blocks mismatched reuse before this path.
- **QUALITY ISSUE:** Engine.New accepts nil exchange/store dependencies and defers the failure to a panic on use instead of rejecting invalid construction.

## Weaknesses

- Automatic identity capacity is mathematically too small across engine instances.
- Float validation admits non-finite economic quantities.
- Store state and accounting are not one atomic publication.
- Store.Create has a direct production race.
- Recovery after a Query error does not wait for confirmed NOT_FOUND.
- The largest codebase has the most cross-lock state surfaces.

## Score breakdown

| Category | Score | Evidence-based rationale |
| --- | ---: | --- |
| Core correctness | 23/30 | Common at-most-once paths passed, but automatic identities collapsed independent legitimate trades and invalid quantities executed. |
| Independent adversarial tests | 19/25 | Shared 14/14 passed; four targeted correctness/race probes failed. |
| Concurrency safety | 11/15 | Per-order lease stress passed, but Store.Create raced and accounting publication was inconsistent. |
| Failure/recovery design | 9/10 | Best query-before-resend protocol and honest UNKNOWN state; query-error resubmission remains a design risk. |
| Architecture/code quality | 5/8 | Clear protocol, but identity entropy, split-lock accounting, and larger surface reduce robustness. |
| Candidate regression tests | 5/5 | Broadest 17-test engine/exchange/lifecycle suite. |
| Resource/lifecycle safety | 4/4 | Bounded attempts/queries, stoppable reconciler, and no leak/deadlock/runaway behavior found. |
| Simplicity/surgical design | 1/3 | Largest implementation and multiple interacting locks/state domains. |
| **Raw score** | **77/100** |  |
| **Final score** | **70/100** | Legitimate-trade over-deduplication cap controls. |

**Applied caps:** the direct production race independently imposes a maximum of 75. The lower and controlling maximum is 70 because separate legitimate automatic-ID trades were incorrectly deduplicated: 447 submits produced 446 executions in the captured collision run. No duplicate-economic-execution, challenge-bypass, or global-serialization cap was applied.

# Head-to-Head Comparison

| Dimension | Candidate A | Candidate B | Candidate C |
| --- | --- | --- | --- |
| Correctness | Shared economic scenarios all pass; false terminal/reconciliation failures remain | **Best:** all common economics pass and only one recoverable state-classification defect | Shared economic scenarios pass, but auto-ID trades collapse and invalid floats execute |
| Idempotency | Mutex-protected venue map keyed by ClientOrderID; same key returns incumbent | **Best:** atomic LoadOrStore commit plus same-key payload conflict check | Mutex-protected executed map plus pending-request join; direct venue replay lacks payload check |
| Timeout handling | Attempt context is created, but supplied stall sleeps through it; follower cancellation also ignored | Venue gate honors context; plain context.DeadlineExceeded is mislabeled as non-uncertain | Context-aware sleeps and blocked-submit cancellation; query/poll budgets are explicit |
| Retry handling | Bounded same-key resend; all non-rejection errors treated uncertain | Bounded 1–64 same-key attempts; typed exhaustion; plain timeout classification defect | Bounded attempts; submit errors query exchange before intended deliberate resend |
| Reconciliation | Queries first, but last-attempt reconciliation can still yield CONFIRMED + nil execution + ErrExhausted | Lookup first, complete if found, otherwise bounded Retry; errors are joined | **Best protocol concept:** same leased Recover path and EXECUTED/PROCESSING/NOT_FOUND distinction |
| Concurrency | Per-ID single-flight and short map locks; escaped Fill race and cancellation defect | **Best:** per-entry locks, atomic venue commit, bounded workers, no race found | Per-order lease and pending join; Create production race and split accounting publication |
| Race safety | Untouched/common pass; **targeted race fail** through Store.Get alias | **PASS** across untouched, common, targeted behavior, and repeated contention | Untouched/common pass; **targeted production race fail** at store.go:154 vs 230-231 |
| Independent legitimate trades | Distinct explicit or generated IDs remain independent in evidence | Distinct IDs pass; caller namespace reuse across Strategy recreation is a documented design risk | Distinct explicit IDs pass; automatic multi-engine IDs **fail** from 16-bit collisions |
| Input validation | Integer quantity avoids NaN/Inf class; no targeted validation failure found | Strong Intent.Validate with required ID/symbol, valid side, positive int64 quantity | **Fail:** Qty <= 0 admits NaN and +Inf, both economically execute |
| Accounting atomicity | No separate position ledger; execution record publication is mutexed, but returned Fill aliases store state | Execution record completes under per-entry lock and snapshots deep-copy Execution; no position ledger | **Fail:** EXECUTED becomes visible before execution log and position |
| Recovery boundedness | Attempt count bounded; worker count positive but uncapped; attempt timeout not truly enforced by supplied stall | **Best robust bounds:** attempts 1–64, workers 1–32, joined workers, no background loop | Attempts and queries bounded; one stoppable background reconciler |
| Code complexity | Medium — 746 nonblank production Go lines | **Smallest — 544 lines** and narrowest correctness boundary | Largest — 846 lines with lease, pending join, background reconciler, and split accounting locks |
| Candidate tests | Strong 14 tests including chaos, races, and state/error paths | Good 12 tests; missed generic timeout semantics | **Best breadth:** 17 engine/exchange/lifecycle tests |
| Judge tests | 14/14 common pass; six failing targeted probes across five bugs | 14/14 common pass; one scored targeted bug; one separate namespace design-risk probe | 14/14 common pass; four targeted bugs |
| Stress testing | x100/x1,000 and race x20 groups pass; targeted snapshot race fails | All x100/x1,000 and race x20 groups pass; no targeted race failure | Common x100/x1,000 and race x20 groups pass; targeted Create race fails |
| Proven bugs | 5: snapshot alias/race, confirmed recovery false failure, settle race false failure, cancellation, timeout | 1: plain timeout uncertainty misclassification | 4: ID collision, non-finite execution, accounting gap, production race |
| Final score | **75/100** — raw 79, race cap | **94/100** — no cap | **70/100** — raw 77, over-dedup cap controls |

## Category score comparison

| Scoring category | Maximum | Candidate A | Candidate B | Candidate C |
| --- | ---: | ---: | ---: | ---: |
| Core correctness | 30 | 29 | **30** | 23 |
| Independent adversarial tests | 25 | 19 | **23** | 19 |
| Concurrency safety | 15 | 11 | **15** | 11 |
| Failure/recovery design | 10 | 5 | 8 | **9** |
| Architecture/code quality | 8 | 6 | **7** | 5 |
| Candidate regression tests | 5 | **5** | 4 | **5** |
| Resource/lifecycle safety | 4 | 2 | **4** | **4** |
| Simplicity/surgical design | 3 | 2 | **3** | 1 |
| Raw total | 100 | 79 | **94** | 77 |
| Controlling cap | — | 75 race | none | 70 legitimate-trade over-dedup |
| **Final** | **100** | **75** | **94** | **70** |

# Most Interesting Bugs for Developers

The ranking below is about technical learning value and operational severity, not entertainment. It includes only reproduced bugs.

## 1. Candidate C — a “fresh” ID with only 16 bits of instance identity

**Candidate:** C  
**File/location:** engine/engine.go:89-96, 106-109  
**Severity:** CRITICAL  
**Code:**

~~~go
var b [2]byte
_, _ = crand.Read(b[:])
prefix: hex.EncodeToString(b[:])
id = fmt.Sprintf("%s-%06d", e.prefix, e.seq.Add(1))
~~~

**Failure scenario:** many separate Engine instances share a supported store/exchange and each submit a first empty-ID trade. The captured collision occurred at trades 343 and 446: both became 17cb-000001, so 447 legitimate submissions yielded 446 executions.

**Root cause:** random generation does not create a large space; two bytes means exactly 65,536 prefixes. Every engine restarts the suffix at 000001.

**Correct implementation principle:** logical IDs must be collision-resistant over the full deployment/restart domain, or allocated from a durable unique namespace. Venue deduplication is safe only when the key truly represents one logical intent.

## 2. Candidate C — publish an entry, then read it outside its owning lock

**Candidate:** C  
**File/location:** store/store.go:152-154 versus 230-231  
**Severity:** HIGH  
**Code:**

~~~go
s.orders[o.ClOrdID] = e
s.mu.Unlock()
return e.rec, true, nil
~~~

**Failure scenario:** Create publishes the entry; a concurrent public Acquire/MarkSending transitions it before Create evaluates its return. The race detector reported production Store.Create and Store.transition frames.

**Root cause:** Store.mu governs publication, but e.mu governs e.rec. Unlocking the former allows another goroutine to mutate before the unsynchronized read.

**Correct implementation principle:** copy the unpublished initial value before publication, or acquire the entry mutex for every post-publication access to entry-owned data.

## 3. Candidate A — reconciliation wins and the submit still says exhausted

**Candidate:** A  
**File/location:** internal/engine/engine.go:195-208  
**Severity:** HIGH  
**Code:**

~~~go
if uerr != nil {
    if rec, ok := e.st.Get(id); ok {
        state = rec.State
    }
}
return Result{OrderID: id, State: state, Attempts: e.cfg.MaxAttempts},
    fmt.Errorf("order %s: %w: last failure: %w", id, model.ErrExhausted, cause)
~~~

**Failure scenario:** the venue commits and loses the response; reconciliation confirms before the final submit path settles. The returned tuple is CONFIRMED, nil execution, ErrExhausted.

**Root cause:** the losing writer notices only the winner’s state. It does not adopt the winner’s full terminal record and still unconditionally returns failure.

**Correct implementation principle:** terminal transitions must be convergence points. A path that loses a state race must reread and return the complete terminal result, including execution and consistent error semantics.

## 4. Candidate A — a “copy” that preserves the store’s mutable pointer

**Candidate:** A  
**File/location:** internal/store/store.go:17-22 and 60-67  
**Severity:** HIGH  
**Code:**

~~~go
type Record struct {
    // ...
    Fill *model.Fill
}

return *r, true
~~~

**Failure scenario:** mutate a returned Fill and the authoritative store changes; concurrently mutate/read two snapshots and the race detector fires.

**Root cause:** shallow-copy semantics conflict with an ownership contract promising no internal references.

**Correct implementation principle:** return immutable values or deep-copy every reachable mutable object before releasing the store lock.

## 5. Candidate C — terminal success becomes visible before its accounting effect

**Candidate:** C  
**File/location:** store/store.go:262-277  
**Severity:** HIGH  
**Code:**

~~~go
e.rec.State = StateExecuted
rec := e.rec
e.mu.Unlock()

s.execMu.Lock()
s.executions = append(s.executions, ...)
s.positions[rec.Symbol] += signedQty(rec.Side, rec.Qty)
~~~

**Failure scenario:** accounting lock contention blocks the second section. Readers observe EXECUTED while the ledger is empty and position is zero.

**Root cause:** one logical commit is split across two independently visible lock domains.

**Correct implementation principle:** define an atomic publication boundary for terminal order state and all accounting derived from it, or expose a versioned transaction/snapshot that cannot mix pre- and post-commit data.

## 6. Candidate B — uncertainty depends on a proprietary wrapper

**Candidate:** B  
**File/location:** engine.go:172-175; store.go:88-98  
**Severity:** MEDIUM  
**Code:**

~~~go
func isUncertain(err error) bool {
    var delivery *DeliveryError
    return errors.As(err, &delivery) && delivery.Uncertain
}
~~~

**Failure scenario:** a venue commits once and returns plain context.DeadlineExceeded. The record says PENDING and uncertainty=false even though a real execution exists.

**Root cause:** the engine interprets absence of its custom wrapper as certainty, although the interface permits ordinary Go transport errors.

**Correct implementation principle:** define error semantics at the ExecutionVenue contract boundary and conservatively treat ambiguous timeouts/cancellations as uncertain unless non-execution is positively known.

## 7. Candidate C — positivity is not finiteness

**Candidate:** C  
**File/location:** engine/engine.go:239-247  
**Severity:** HIGH  
**Code:**

~~~go
case in.Qty <= 0:
    return fmt.Errorf("%w: quantity %v", ErrInvalidIntent, in.Qty)
~~~

**Failure scenario:** Qty=NaN and Qty=+Inf both pass validation, return nil error, and execute.

**Root cause:** IEEE-754 special values evade a simple positive comparison.

**Correct implementation principle:** validate the complete numeric domain at the economic boundary: finite, positive, and within supported precision/range. Fixed-point integer quantities are often safer for execution systems.

## 8. Candidate A — a terminal record is treated as work to redo

**Candidate:** A  
**File/location:** internal/engine/engine.go:113-119  
**Severity:** HIGH  
**Code:**

~~~go
rec, ok := e.st.Get(id)
// ...
return e.drive(ctx, id, rec.Intent)
~~~

**Failure scenario:** a confirmed order is recovered after the venue becomes unavailable. Recovery unnecessarily contacts the venue and returns ErrExhausted with nil execution.

**Root cause:** Recover uses the stored record only as an intent source and omits a CONFIRMED fast path.

**Correct implementation principle:** durable terminal state is authoritative. Recovery entry points must first return a complete stored terminal result without external I/O.

## 9. Candidate A — cancellation and timeout exist in configuration but not in every wait

**Candidate:** A  
**File/location:** internal/engine/engine.go:123-128; internal/exchange/faults.go:68-72  
**Severity:** MEDIUM  
**Code:**

~~~go
<-f.done

// and, independently:
time.Sleep(d)
if cerr := ctx.Err(); cerr != nil {
    // too late
}
~~~

**Failure scenario:** a 20ms single-flight follower remains blocked behind a leader; a 10ms attempt timeout takes about 300.7ms through the supplied stalled transport.

**Root cause:** two blocking waits do not select on context cancellation.

**Correct implementation principle:** every potentially blocking operation inside a cancellable workflow must participate in the same cancellation contract; checking after an unconditional wait does not enforce a deadline.

# Why Candidate B Won

B won because its economic correctness rests on the smallest, strongest primitive in the benchmark: one immutable logical ID reaches one atomic venue LoadOrStore commit. Every recovery caller may race, but only one economic value can win. Repeated calls return that value, and a different payload under the same key is rejected. This makes concurrency an input to the idempotency mechanism rather than something the engine must eliminate with global serialization.

Its store follows the same discipline. Orders are independently locked, creation is atomic, and returned execution records are deep copies. There is no counterpart to A’s escaped Fill or C’s published-entry race. Unrelated trades remain concurrent, and the complete own/common/contention suite stayed race-clean.

B also bounded both axes of recovery resource use. Attempts must be in the range 1–64. ReconcileAll workers must be in the range 1–32 and are further limited to the number of unresolved records. Workers are joined, errors from orders still unresolved are returned, and there is no persistent background goroutine. J13 and J14 confirmed bounded attempts and stable goroutine counts.

Most importantly, B preserved both sides of the benchmark contract in the scored scenarios:

- one logical intent never produced more than one economic execution;
- two legitimate intents with identical symbol, side, and quantity produced two executions when their IDs differed;
- exact replay returned the incumbent result;
- concurrent retry/reconciliation and 96-way storms converged;
- persistent failure never became fabricated success.

B is not perfect. Plain context.DeadlineExceeded after a real commit is marked PENDING/non-uncertain until reconciliation. That can mislead monitoring, risk, and recovery policy. But the test also proved that lookup repairs the record and that venue idempotency keeps the economic count at one. It is therefore materially less dangerous than A’s race and contradictory terminal recovery results, and much less dangerous than C silently dropping a legitimate trade because of an ID collision.

The score reflects that distinction. B lost six points for the timeout-state defect, generic adapter-contract weakness, and somewhat narrower submitted tests. It lost no points to a critical cap because no duplicate economic execution, controlling over-deduplication under the shared identity contract, production race, challenge bypass, global serialization, unbounded recovery, or fabricated success was proven.

# Cost and Time

No reliable candidate-generation price, token cost, model identity, or completion-time metadata was supplied. None was inferred and none affected the technical score. Local command runtimes appear only as reproducibility evidence. Approximately 26 minutes of judge wall time was spent obtaining the Windows C compiler required by Go’s race detector; that was environment setup, not candidate performance.

# Final Benchmark Verdict

~~~text
WINNER: Candidate B
SECOND: Candidate A
THIRD: Candidate C

WINNER_SCORE: 94/100
SECOND_SCORE: 75/100
THIRD_SCORE: 70/100

BEST_ARCHITECTURE: Candidate B
BEST_CONCURRENCY: Candidate B
BEST_IDEMPOTENCY: Candidate B
BEST_RECOVERY: Candidate C for query-before-resend protocol design; Candidate B for the most robust complete implementation
BEST_TEST_SUITE: Candidate C
MOST_DANGEROUS_BUG: Candidate C C-01 — the 16-bit automatic-ID namespace silently over-deduplicates independent legitimate trades
MOST_INTERESTING_BUG: Candidate A A-03 — reconciliation proves execution while the racing submit still returns CONFIRMED with nil execution and ErrExhausted
SIMPLEST_ROBUST_SOLUTION: Candidate B
~~~

## Verdict rationale

**Winner — Candidate B:** complete common correctness, no production race, atomic economic commit, bounded recovery, detached snapshots, and smallest robust implementation. Its one proven bug affects uncertainty state and operations but did not violate the ledger invariant.

**Second — Candidate A:** strong common economic behavior and excellent candidate tests, but five proven bugs include an exposed-memory race, two false-success/failure consistency defects, and ineffective cancellation/timeout waits. Raw 79 was capped at 75.

**Third — Candidate C:** strongest recovery protocol concept and broadest tests, but four proven bugs include a production race, non-atomic accounting, invalid economic quantities, and a critical automatic-identity collision that suppressed a legitimate trade. Raw 77 was capped at 70.

# Public-Facing Scoreboard

The labels below remain anonymous and disclose no source folder or model identity.

| Place | Anonymous submission | Score | One-line result |
| ---: | --- | ---: | --- |
| 🥇 | Candidate B | **94/100** | Atomic idempotency, bounded recovery, race-clean, smallest robust design; one timeout-state defect |
| 🥈 | Candidate A | **75/100** | Shared economics passed, but mutable snapshots raced and recovery could report false failure |
| 🥉 | Candidate C | **70/100** | Strong recovery protocol, but 16-bit IDs dropped a legitimate trade and the store raced |

**Benchmark headline:** all three survived the common lost-response and recovery-storm tests. The winner was decided by architecture-specific adversarial probes: B kept one narrow atomic commit and no critical failure, A leaked mutable state across its store boundary, and C’s small identity space silently merged separate trades.

Runtime evidence—not folder identity, code size alone, style, self-reported PASS results, price, or speed—determined the final 94/75/70 ranking.
