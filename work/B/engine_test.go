// free signals: https://194-242-56-10.sslip.io/m/gh
package traderace

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

const tenthBTC = 10_000_000 * Satoshi

func TestNormalOrderExecutesExactlyOnce(t *testing.T) {
	t.Parallel()
	engine, store, exchange := newTestSystem(t, 3, nil)
	intent := btcIntent("normal", Buy)

	execution, err := engine.Submit(t.Context(), intent)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if execution.Intent != intent {
		t.Fatalf("executed wrong intent: %+v", execution.Intent)
	}
	assertExecutionCount(t, exchange, 1)
	assertState(t, store, intent.ID, StateExecuted, 1)
}

func TestFailureBeforeProcessingRecovers(t *testing.T) {
	t.Parallel()
	intent := btcIntent("before", Buy)
	plans := map[OrderID][]FaultStep{
		intent.ID: {{Mode: FaultBeforeProcessing}, {Mode: FaultSuccess}},
	}
	engine, store, exchange := newTestSystem(t, 2, plans)

	if _, err := engine.Submit(t.Context(), intent); err != nil {
		t.Fatalf("submit: %v", err)
	}
	assertExecutionCount(t, exchange, 1)
	assertState(t, store, intent.ID, StateExecuted, 2)
}

func TestExecutedResponseLostIsReconciled(t *testing.T) {
	t.Parallel()
	intent := btcIntent("lost", Buy)
	plans := map[OrderID][]FaultStep{
		intent.ID: {{Mode: FaultExecuteThenLoseResponse}},
	}
	engine, store, exchange := newTestSystem(t, 1, plans)

	_, err := engine.Submit(t.Context(), intent)
	if !errors.Is(err, ErrRecoveryExhausted) || !errors.Is(err, ErrResponseLost) {
		t.Fatalf("expected exhausted ambiguous result, got %v", err)
	}
	assertExecutionCount(t, exchange, 1)
	assertState(t, store, intent.ID, StateUncertain, 1)

	if _, err := engine.Reconcile(t.Context(), intent.ID); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	assertExecutionCount(t, exchange, 1)
	assertState(t, store, intent.ID, StateExecuted, 1)
}

func TestConsecutiveUncertainFailuresRemainOneExecution(t *testing.T) {
	t.Parallel()
	intent := btcIntent("many-lost", Buy)
	plans := map[OrderID][]FaultStep{
		intent.ID: {
			{Mode: FaultExecuteThenLoseResponse},
			{Mode: FaultExecuteThenLoseResponse},
			{Mode: FaultExecuteThenLoseResponse},
			{Mode: FaultSuccess},
		},
	}
	engine, store, exchange := newTestSystem(t, 4, plans)

	if _, err := engine.Submit(t.Context(), intent); err != nil {
		t.Fatalf("submit: %v", err)
	}
	assertExecutionCount(t, exchange, 1)
	record := assertState(t, store, intent.ID, StateExecuted, 4)
	if !record.UncertaintyObserved {
		t.Fatal("store did not preserve observation of uncertainty")
	}
}

func TestRetryAndReconciliationRace(t *testing.T) {
	intent := btcIntent("retry-reconcile-race", Buy)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	plans := map[OrderID][]FaultStep{
		intent.ID: {
			{Mode: FaultBeforeProcessing},
			{Mode: FaultSuccess, Entered: entered, Release: release},
			{Mode: FaultSuccess, Entered: entered, Release: release},
		},
	}
	engine, store, exchange := newTestSystem(t, 1, plans)
	if _, err := engine.Submit(t.Context(), intent); !errors.Is(err, ErrRecoveryExhausted) {
		t.Fatalf("expected initial failure, got %v", err)
	}

	retryDone := make(chan error, 1)
	reconcileDone := make(chan error, 1)
	go func() {
		_, err := engine.Retry(t.Context(), intent.ID)
		retryDone <- err
	}()
	go func() { reconcileDone <- engine.ReconcileAll(t.Context()) }()

	waitForEntries(t, entered, 2)
	close(release)
	if err := <-retryDone; err != nil {
		t.Fatalf("retry: %v", err)
	}
	if err := <-reconcileDone; err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	assertExecutionCount(t, exchange, 1)
	assertState(t, store, intent.ID, StateExecuted, 3)
}

func TestManyConcurrentRecoveries(t *testing.T) {
	const callers = 64
	intent := btcIntent("recovery-storm", Buy)
	entered := make(chan struct{}, callers)
	release := make(chan struct{})
	steps := make([]FaultStep, 1, callers+1)
	steps[0] = FaultStep{Mode: FaultBeforeProcessing}
	for range callers {
		steps = append(steps, FaultStep{Mode: FaultSuccess, Entered: entered, Release: release})
	}
	engine, store, exchange := newTestSystem(t, 1, map[OrderID][]FaultStep{intent.ID: steps})
	if _, err := engine.Submit(t.Context(), intent); !errors.Is(err, ErrRecoveryExhausted) {
		t.Fatalf("expected initial failure, got %v", err)
	}

	errs := make(chan error, callers)
	var started sync.WaitGroup
	started.Add(callers)
	for range callers {
		go func() {
			started.Done()
			_, err := engine.Retry(t.Context(), intent.ID)
			errs <- err
		}()
	}
	started.Wait()
	waitForEntries(t, entered, callers)
	close(release)
	for range callers {
		if err := <-errs; err != nil {
			t.Fatalf("concurrent retry: %v", err)
		}
	}
	assertExecutionCount(t, exchange, 1)
	assertState(t, store, intent.ID, StateExecuted, callers+1)
}

func TestIdenticalLegitimateBuysBothExecute(t *testing.T) {
	t.Parallel()
	engine, _, exchange := newTestSystem(t, 2, nil)
	strategy, err := NewStrategy("duplicate-looking")
	if err != nil {
		t.Fatal(err)
	}
	first, _ := strategy.Intent("BTCUSDT", Buy, tenthBTC)
	second, _ := strategy.Intent("BTCUSDT", Buy, tenthBTC)
	if first.ID == second.ID {
		t.Fatal("strategy generated duplicate logical IDs")
	}
	if _, err := engine.Submit(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	assertExecutionCount(t, exchange, 2)
}

func TestBuyThenSellBothExecute(t *testing.T) {
	t.Parallel()
	engine, _, exchange := newTestSystem(t, 2, nil)
	buy := btcIntent("round-trip-buy", Buy)
	sell := btcIntent("round-trip-sell", Sell)
	if _, err := engine.Submit(t.Context(), buy); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Submit(t.Context(), sell); err != nil {
		t.Fatal(err)
	}
	assertExecutionCount(t, exchange, 2)
}

func TestDifferentOrdersDoNotInterfere(t *testing.T) {
	t.Parallel()
	uncertain := btcIntent("isolated-uncertain", Buy)
	normal := btcIntent("isolated-normal", Buy)
	plans := map[OrderID][]FaultStep{
		uncertain.ID: {
			{Mode: FaultExecuteThenLoseResponse},
			{Mode: FaultExecuteThenLoseResponse},
		},
	}
	engine, store, exchange := newTestSystem(t, 2, plans)
	if _, err := engine.Submit(t.Context(), uncertain); !errors.Is(err, ErrRecoveryExhausted) {
		t.Fatalf("expected uncertain order to exhaust, got %v", err)
	}
	if _, err := engine.Submit(t.Context(), normal); err != nil {
		t.Fatalf("normal order was affected: %v", err)
	}
	assertState(t, store, uncertain.ID, StateUncertain, 2)
	assertState(t, store, normal.ID, StateExecuted, 1)
	if _, err := engine.Reconcile(t.Context(), uncertain.ID); err != nil {
		t.Fatalf("reconcile uncertain order: %v", err)
	}
	assertExecutionCount(t, exchange, 2)
}

func TestLogicalIdentityCannotChangePayload(t *testing.T) {
	t.Parallel()
	engine, _, exchange := newTestSystem(t, 2, nil)
	first := btcIntent("immutable-id", Buy)
	if _, err := engine.Submit(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	changed := first
	changed.Quantity++
	if _, err := engine.Submit(t.Context(), changed); !errors.Is(err, ErrOrderIdentityClash) {
		t.Fatalf("expected identity clash, got %v", err)
	}
	assertExecutionCount(t, exchange, 1)
}

func TestRecoveryIsBounded(t *testing.T) {
	t.Parallel()
	intent := btcIntent("bounded", Buy)
	steps := make([]FaultStep, 5)
	for i := range steps {
		steps[i].Mode = FaultExecuteThenLoseResponse
	}
	engine, store, exchange := newTestSystem(t, 3, map[OrderID][]FaultStep{intent.ID: steps})
	if _, err := engine.Submit(t.Context(), intent); !errors.Is(err, ErrRecoveryExhausted) {
		t.Fatalf("expected recovery exhaustion, got %v", err)
	}
	if got := exchange.RequestCount(intent.ID); got != 3 {
		t.Fatalf("request count = %d, want 3", got)
	}
	assertExecutionCount(t, exchange, 1)
	assertState(t, store, intent.ID, StateUncertain, 3)
}

func TestCancelledDelayedRequestNeverExecutes(t *testing.T) {
	intent := btcIntent("cancelled-delay", Buy)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	plans := map[OrderID][]FaultStep{
		intent.ID: {{Mode: FaultSuccess, Entered: entered, Release: release}},
	}
	engine, _, exchange := newTestSystem(t, 1, plans)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := engine.Submit(ctx, intent)
		done <- err
	}()
	waitForEntries(t, entered, 1)
	cancel()
	if err := <-done; err == nil {
		t.Fatal("expected cancelled delayed request to fail")
	}
	assertExecutionCount(t, exchange, 0)
	if _, err := engine.Retry(t.Context(), intent.ID); err != nil {
		t.Fatalf("retry after cancellation: %v", err)
	}
	assertExecutionCount(t, exchange, 1)
}

func newTestSystem(t *testing.T, attempts int, plans map[OrderID][]FaultStep) (*Engine, *OrderStore, *SimulatedExchange) {
	t.Helper()
	store := NewOrderStore()
	exchange, err := NewSimulatedExchange(plans)
	if err != nil {
		t.Fatalf("new exchange: %v", err)
	}
	engine, err := NewEngine(store, exchange, EngineConfig{
		AttemptsPerRecovery: attempts,
		ReconcileWorkers:    4,
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	return engine, store, exchange
}

func btcIntent(id string, side Side) Intent {
	return Intent{ID: OrderID(id), Symbol: "BTCUSDT", Side: side, Quantity: tenthBTC}
}

func assertExecutionCount(t *testing.T, exchange *SimulatedExchange, want uint64) {
	t.Helper()
	if got := exchange.ExecutionCount(); got != want {
		t.Fatalf("economic executions = %d, want %d; records=%+v", got, want, exchange.Executions())
	}
}

func assertState(t *testing.T, store *OrderStore, id OrderID, state OrderState, attempts int) OrderRecord {
	t.Helper()
	record, err := store.Get(id)
	if err != nil {
		t.Fatalf("get order: %v", err)
	}
	if record.State != state || record.Attempts != attempts {
		t.Fatalf("order %s state/attempts = %s/%d, want %s/%d", id, record.State, record.Attempts, state, attempts)
	}
	return record
}

func waitForEntries(t *testing.T, entered <-chan struct{}, count int) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for i := 0; i < count; i++ {
		select {
		case <-entered:
		case <-deadline.C:
			t.Fatalf("only %d/%d requests reached the exchange gate", i, count)
		}
	}
}

func ExampleEngine() {
	store := NewOrderStore()
	exchange, _ := NewSimulatedExchange(nil)
	engine, _ := NewEngine(store, exchange, EngineConfig{AttemptsPerRecovery: 3, ReconcileWorkers: 2})
	intent := Intent{ID: "strategy-a-42", Symbol: "BTCUSDT", Side: Buy, Quantity: tenthBTC}
	execution, err := engine.Submit(context.Background(), intent)
	fmt.Println(execution.Intent.Side, execution.Intent.Quantity, err)
	// Output: BUY 10000000 <nil>
}
