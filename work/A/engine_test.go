// 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
package main_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"traderace/internal/engine"
	"traderace/internal/exchange"
	"traderace/internal/model"
	"traderace/internal/reconciler"
	"traderace/internal/store"
)

const (
	testAttemptTimeout = 30 * time.Millisecond
	testStall          = 250 * time.Millisecond
	testBackoff        = 2 * time.Millisecond
	settleDeadline     = 3 * time.Second
)

var (
	btcBuy  = model.OrderIntent{Symbol: "BTCUSDT", Side: model.Buy, Quantity: "0.10"}
	btcSell = model.OrderIntent{Symbol: "BTCUSDT", Side: model.Sell, Quantity: "0.10"}
)

// seqIDs hands out deterministic client order IDs so fault scripts can
// target specific logical orders.
func seqIDs() func() string {
	n := 0
	return func() string {
		n++
		return fmt.Sprintf("C-%03d", n)
	}
}

type stack struct {
	sim *exchange.Sim
	ex  *exchange.Flaky
	st  *store.Store
	eng *engine.Engine
	rec *reconciler.Reconciler
}

func newStack(t *testing.T, cfg engine.Config, script exchange.FaultScript) *stack {
	t.Helper()
	if cfg.NewOrderID == nil {
		cfg.NewOrderID = seqIDs()
	}
	if cfg.AttemptTimeout == 0 {
		cfg.AttemptTimeout = testAttemptTimeout
	}
	if cfg.Backoff == 0 {
		cfg.Backoff = testBackoff
	}
	sim := exchange.NewSim()
	ex := exchange.NewFlaky(sim, script)
	st := store.New()
	eng, err := engine.New(ex, st, cfg)
	if err != nil {
		t.Fatalf("engine: %v", err)
	}
	rec, err := reconciler.New(ex, st, eng, 4)
	if err != nil {
		t.Fatalf("reconciler: %v", err)
	}
	return &stack{sim: sim, ex: ex, st: st, eng: eng, rec: rec}
}

func mustConfirm(t *testing.T, res engine.Result, err error) engine.Result {
	t.Helper()
	if err != nil {
		t.Fatalf("expected confirmation, got: %v", err)
	}
	if res.State != model.StateConfirmed {
		t.Fatalf("state=%s, want CONFIRMED", res.State)
	}
	if res.Execution == nil || res.Execution.ExecutionID == "" {
		t.Fatal("confirmation without execution id")
	}
	return res
}

// Convenience drivers that fail the test unless the outcome is CONFIRMED.
func (s *stack) submitNew(t *testing.T) engine.Result {
	t.Helper()
	res, err := s.eng.Submit(context.Background(), btcBuy)
	return mustConfirm(t, res, err)
}

func (s *stack) submitKeyed(t *testing.T, id string, intent model.OrderIntent) engine.Result {
	t.Helper()
	res, err := s.eng.SubmitKeyed(context.Background(), id, intent)
	return mustConfirm(t, res, err)
}

func (s *stack) confirmRecover(t *testing.T, eng *engine.Engine, id string) engine.Result {
	t.Helper()
	res, err := eng.Recover(context.Background(), id)
	return mustConfirm(t, res, err)
}

func (s *stack) recordState(t *testing.T, id string) store.Record {
	t.Helper()
	rec, ok := s.st.Get(id)
	if !ok {
		t.Fatalf("order %s missing from store", id)
	}
	return rec
}

// assertExactlyOneExecution verifies the core invariant for one logical
// order: exactly one venue execution under its client order ID, one
// recorded fill, and the fill is a faithful echo of what the venue did.
func assertExactlyOneExecution(t *testing.T, s *stack, id string) {
	t.Helper()
	var mine []model.Execution
	for _, e := range s.sim.Executions() {
		if e.ClientOrderID == id {
			mine = append(mine, e)
		}
	}
	if len(mine) != 1 {
		t.Fatalf("venue executions for %s=%d, want exactly 1", id, len(mine))
	}
	rec := s.recordState(t, id)
	if rec.State != model.StateConfirmed {
		t.Fatalf("state=%s, want CONFIRMED", rec.State)
	}
	if rec.Fill == nil || rec.Fill.ExecutionID != mine[0].ExecutionID {
		t.Fatalf("fill %+v does not match venue execution %+v", rec.Fill, mine[0])
	}
	if mine[0].Quantity != rec.Intent.Quantity || mine[0].Side != rec.Intent.Side || mine[0].Symbol != rec.Intent.Symbol {
		t.Fatalf("venue execution %+v altered the intent %+v", mine[0], rec.Intent)
	}
}

func assertExecCount(t *testing.T, s *stack, want int) {
	t.Helper()
	if got := s.sim.ExecCount(); got != want {
		t.Fatalf("venue executions=%d, want %d", got, want)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(settleDeadline)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// --- Scenario 1 ---------------------------------------------------------

func TestNormalOrderExecutesExactlyOnce(t *testing.T) {
	s := newStack(t, engine.Config{}, exchange.FaultScript{})
	res := s.submitNew(t)
	if res.Attempts != 1 {
		t.Fatalf("attempts=%d, want 1", res.Attempts)
	}
	assertExactlyOneExecution(t, s, res.OrderID)
}

// --- Scenario 2 ---------------------------------------------------------

func TestRequestLostBeforeExecutionRecovers(t *testing.T) {
	s := newStack(t, engine.Config{MaxAttempts: 3}, exchange.FaultScript{
		FailBeforeExec: map[string]int{"C-001": 1},
	})
	res := s.submitKeyed(t, "C-001", btcBuy)
	if res.Attempts != 2 {
		t.Fatalf("attempts=%d, want 2", res.Attempts)
	}
	assertExecCount(t, s, 1)
	assertExactlyOneExecution(t, s, "C-001")
}

// --- Scenario 3 ---------------------------------------------------------

func TestResponseLostAfterExecutionRecovers(t *testing.T) {
	s := newStack(t, engine.Config{MaxAttempts: 3}, exchange.FaultScript{
		DropAfterExec: map[string]int{"C-001": 1},
	})
	res := s.submitKeyed(t, "C-001", btcBuy)
	if res.Attempts != 2 {
		t.Fatalf("attempts=%d, want 2", res.Attempts)
	}
	assertExecCount(t, s, 1)
	assertExactlyOneExecution(t, s, "C-001")
}

// --- Scenario 4 ---------------------------------------------------------

func TestConsecutiveUncertainFailuresStillExecuteOnce(t *testing.T) {
	s := newStack(t, engine.Config{MaxAttempts: 5}, exchange.FaultScript{
		DropAfterExec: map[string]int{"C-001": 3},
	})
	res := s.submitKeyed(t, "C-001", btcBuy)
	if res.Attempts != 4 {
		t.Fatalf("attempts=%d, want 4", res.Attempts)
	}
	assertExecCount(t, s, 1)
	assertExactlyOneExecution(t, s, "C-001")
}

// Additional uncertain-failure shape: response arrives past the caller's
// per-attempt deadline even though the venue finished its work.
func TestResponseStalledPastDeadlineStillExecutesOnce(t *testing.T) {
	s := newStack(t, engine.Config{MaxAttempts: 3}, exchange.FaultScript{
		StallFirstResponse: map[string]time.Duration{"C-001": testStall},
	})
	res := s.submitKeyed(t, "C-001", btcBuy)
	if res.Attempts != 2 {
		t.Fatalf("attempts=%d, want 2", res.Attempts)
	}
	assertExecCount(t, s, 1)
	assertExactlyOneExecution(t, s, "C-001")
}

// Bounded retries must end in an honest UNRESOLVED state (never a fake
// success), and reconciliation must still resolve it to the single real
// execution afterwards.
func TestUnresolvedOrderRecoveredByReconciliationAndFreshEngine(t *testing.T) {
	s := newStack(t, engine.Config{MaxAttempts: 1}, exchange.FaultScript{
		DropAfterExec: map[string]int{"C-001": 2},
	})
	ctx := context.Background()

	_, err := s.eng.SubmitKeyed(ctx, "C-001", btcBuy)
	if !errors.Is(err, model.ErrExhausted) {
		t.Fatalf("err=%v, want ErrExhausted", err)
	}
	if rec := s.recordState(t, "C-001"); rec.State != model.StateUnresolved {
		t.Fatalf("state=%s, want UNRESOLVED", rec.State)
	}
	if got := s.sim.ExecCount(); got != 1 {
		t.Fatalf("venue executions=%d, want 1 (executed but unacknowledged)", got)
	}

	sum, err := s.rec.Pass(ctx)
	if err != nil {
		t.Fatalf("pass: %v", err)
	}
	if sum.Confirmed != 1 {
		t.Fatalf("summary=%+v, want one confirmation", sum)
	}
	assertExecCount(t, s, 1)
	assertExactlyOneExecution(t, s, "C-001")

	// A fresh engine over the same store/venue (process restart) resolves
	// it too, without any new economic effect.
	eng2, err := engine.New(s.ex, s.st, engine.Config{MaxAttempts: 2, NewOrderID: seqIDs()})
	if err != nil {
		t.Fatalf("second engine: %v", err)
	}
	s.confirmRecover(t, eng2, "C-001")
	assertExecCount(t, s, 1)
	assertExactlyOneExecution(t, s, "C-001")
}

// --- Scenario 5 ---------------------------------------------------------

func TestRetryAndReconciliationRace(t *testing.T) {
	s := newStack(t, engine.Config{MaxAttempts: 10}, exchange.FaultScript{
		DropAfterExec: map[string]int{"C-001": 1},
		FailQueries:   map[string]int{"C-001": 2},
	})
	ctx := context.Background()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() { // normal retry path
		defer wg.Done()
		res, err := s.eng.SubmitKeyed(ctx, "C-001", btcBuy)
		if err != nil || res.State != model.StateConfirmed {
			t.Errorf("submit: state=%s err=%v", res.State, err)
		}
	}()

	go func() { // reconciliation racing the retry loop
		defer wg.Done()
		for i := 0; i < 100; i++ {
			if rec, ok := s.st.Get("C-001"); ok && rec.State == model.StateConfirmed {
				return
			}
			s.rec.Pass(ctx)
		}
	}()

	wg.Wait()
	waitFor(t, "settled order", func() bool {
		rec, ok := s.st.Get("C-001")
		return ok && rec.State == model.StateConfirmed
	})
	assertExecCount(t, s, 1)
	assertExactlyOneExecution(t, s, "C-001")
}

// --- Scenario 6 ---------------------------------------------------------

func TestRecoveryStormStillExecutesOnce(t *testing.T) {
	s := newStack(t, engine.Config{MaxAttempts: 2}, exchange.FaultScript{
		FailBeforeExec: map[string]int{"C-001": 2}, // exhaust budget before the venue ever sees the order
	})
	ctx := context.Background()

	if _, err := s.eng.SubmitKeyed(ctx, "C-001", btcBuy); !errors.Is(err, model.ErrExhausted) {
		t.Fatalf("err=%v, want ErrExhausted", err)
	}
	if rec := s.recordState(t, "C-001"); rec.State != model.StateUnresolved {
		t.Fatalf("state=%s, want UNRESOLVED", rec.State)
	}
	if s.sim.ExecCount() != 0 {
		t.Fatal("venue must not know the order yet")
	}

	const fans = 32
	var wg sync.WaitGroup
	seen := make([]string, fans)

	for i := 0; i < fans; i++ { // concurrent engine recovery attempts
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := s.eng.Recover(ctx, "C-001")
			if err != nil {
				t.Errorf("recover: %v", err)
				return
			}
			seen[i] = res.Execution.ExecutionID
		}(i)
	}
	for i := 0; i < fans; i++ { // concurrent raw submissions bypassing the engine entirely
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.ex.Execute(ctx, model.ExecutionRequest{ClientOrderID: "C-001", Intent: btcBuy}); err != nil {
				t.Errorf("raw execute: %v", err)
			}
		}()
	}
	wg.Wait()

	assertExecCount(t, s, 1)
	assertExactlyOneExecution(t, s, "C-001")
	unique := make(map[string]bool)
	for _, id := range seen {
		unique[id] = true
	}
	if len(unique) != 1 {
		t.Fatalf("recovery observed divergent executions: %v", unique)
	}
}

// --- Scenario 7 ---------------------------------------------------------

func TestTwoIdenticalBuysAreTwoExecutions(t *testing.T) {
	s := newStack(t, engine.Config{}, exchange.FaultScript{})
	r1 := s.submitNew(t)
	r2 := s.submitNew(t)

	if r1.OrderID == r2.OrderID {
		t.Fatal("distinct intents must get distinct client order ids")
	}
	if r1.Execution.ExecutionID == r2.Execution.ExecutionID {
		t.Fatal("identical buys must produce distinct executions")
	}
	if got := s.sim.ExecCount(); got != 2 {
		t.Fatalf("executions=%d, want 2", got)
	}
}

// --- Scenario 8 ---------------------------------------------------------

func TestBuyThenSellBothExecute(t *testing.T) {
	s := newStack(t, engine.Config{}, exchange.FaultScript{})
	s.submitNew(t)
	s.submitKeyed(t, "C-002", btcSell)

	ledger := s.sim.Executions()
	buys, sells := 0, 0
	for _, e := range ledger {
		switch e.Side {
		case model.Buy:
			buys++
		case model.Sell:
			sells++
		}
		if e.Quantity != "0.10" {
			t.Fatalf("quantity drifted: %+v", e)
		}
	}
	if buys != 1 || sells != 1 || len(ledger) != 2 {
		t.Fatalf("ledger sides wrong: buys=%d sells=%d total=%d", buys, sells, len(ledger))
	}
}

// --- Scenario 9 ---------------------------------------------------------

func TestIndependentOrdersDoNotInterfere(t *testing.T) {
	s := newStack(t, engine.Config{MaxAttempts: 6}, exchange.FaultScript{
		DropAfterExec:      map[string]int{"C-001": 2},
		StallFirstResponse: map[string]time.Duration{"C-003": testStall},
	})
	ctx := context.Background()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() { // noisy neighbour with two lost responses
		defer wg.Done()
		res, err := s.eng.SubmitKeyed(ctx, "C-001", btcBuy)
		if err != nil || res.State != model.StateConfirmed {
			t.Errorf("C-001: state=%s err=%v", res.State, err)
			return
		}
		if res.Attempts != 3 {
			t.Errorf("C-001 attempts=%d, want 3", res.Attempts)
		}
	}()

	go func() { // stalled-response neighbour
		defer wg.Done()
		res, err := s.eng.SubmitKeyed(ctx, "C-003", model.OrderIntent{Symbol: "BTCUSDT", Side: model.Buy, Quantity: "0.05"})
		if err != nil || res.State != model.StateConfirmed {
			t.Errorf("C-003: state=%s err=%v", res.State, err)
			return
		}
		if res.Attempts != 2 {
			t.Errorf("C-003 attempts=%d, want 2", res.Attempts)
		}
	}()

	clean := s.submitKeyed(t, "C-002", model.OrderIntent{Symbol: "ETHUSDT", Side: model.Sell, Quantity: "3"})
	if clean.Attempts != 1 {
		t.Errorf("C-002 attempts=%d, want 1 (must be untouched by neighbours)", clean.Attempts)
	}
	wg.Wait()

	if got := s.sim.ExecCount(); got != 3 {
		t.Fatalf("executions=%d, want 3", got)
	}
	for id := range map[string]bool{"C-001": true, "C-002": true, "C-003": true} {
		assertExactlyOneExecution(t, s, id)
	}
}

// --- Error classification and store semantics ---------------------------

func TestUsefulErrorClassification(t *testing.T) {
	s := newStack(t, engine.Config{MaxAttempts: 1}, exchange.FaultScript{
		FailBeforeExec: map[string]int{"C-001": 1},
	})
	ctx := context.Background()

	_, err := s.eng.SubmitKeyed(ctx, "C-001", btcBuy)
	if !errors.Is(err, model.ErrExhausted) || !errors.Is(err, model.ErrUnknownOutcome) {
		t.Fatalf("err=%v, want exhaustion caused by unknown outcome", err)
	}

	_, err = s.eng.SubmitKeyed(ctx, "C-002", model.OrderIntent{Symbol: "BTCUSDT", Side: "HOLD", Quantity: "0.10"})
	if !errors.Is(err, model.ErrRejected) {
		t.Fatalf("err=%v, want rejection", err)
	}

	_, err = s.eng.Recover(ctx, "C-nope")
	if !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("err=%v, want not found", err)
	}
}

func TestStoreConfirmIsIdempotentUnderRacingWriters(t *testing.T) {
	st := store.New()
	if !st.CreateIfAbsent("X", btcBuy) {
		t.Fatal("initial create failed")
	}
	first := model.Fill{ExecutionID: "E-1", Quantity: "0.10"}

	r1, err := st.Confirm("X", first)
	if err != nil || r1.State != model.StateConfirmed {
		t.Fatalf("first confirm: rec=%+v err=%v", r1, err)
	}

	const racers = 16
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec, err := st.Confirm("X", model.Fill{ExecutionID: fmt.Sprintf("E-loser-%d", i), Quantity: "9"})
			if err != nil {
				t.Errorf("idempotent confirm errored: %v", err)
				return
			}
			if rec.Fill.ExecutionID != first.ExecutionID {
				t.Errorf("fill overwritten by loser: %+v", rec.Fill)
			}
		}()
	}
	wg.Wait()

	if err := st.Fail("X"); err == nil {
		t.Fatal("FAIL from CONFIRMED must be rejected")
	}
}
