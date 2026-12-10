// 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
package traderace

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

func judgeBIntent(id string, side Side) Intent {
	return Intent{ID: OrderID(id), Symbol: "BTCUSDT", Side: side, Quantity: 12_500_000}
}

type judgeBStack struct {
	eng *Engine
	st  *OrderStore
	ex  *SimulatedExchange
}

func newJudgeB(t *testing.T, attempts int, plans map[OrderID][]FaultStep) *judgeBStack {
	t.Helper()
	st := NewOrderStore()
	ex, err := NewSimulatedExchange(plans)
	if err != nil {
		t.Fatal(err)
	}
	eng, err := NewEngine(st, ex, EngineConfig{AttemptsPerRecovery: attempts, ReconcileWorkers: 8})
	if err != nil {
		t.Fatal(err)
	}
	return &judgeBStack{eng: eng, st: st, ex: ex}
}

func assertJudgeBExecutions(t *testing.T, s *judgeBStack, want uint64) {
	t.Helper()
	if got := s.ex.ExecutionCount(); got != want {
		t.Fatalf("economic executions=%d, want %d; ledger=%+v", got, want, s.ex.Executions())
	}
}

func TestJudgeB_J1NormalExecution(t *testing.T) {
	s := newJudgeB(t, 3, nil)
	in := judgeBIntent("j1", Buy)
	exec, err := s.eng.Submit(context.Background(), in)
	if err != nil || exec.Intent != in {
		t.Fatalf("submit=%+v err=%v", exec, err)
	}
	assertJudgeBExecutions(t, s, 1)
}

func TestJudgeB_J2FailureBeforeExecution(t *testing.T) {
	in := judgeBIntent("j2", Buy)
	s := newJudgeB(t, 3, map[OrderID][]FaultStep{in.ID: {
		{Mode: FaultBeforeProcessing}, {Mode: FaultBeforeProcessing}, {Mode: FaultSuccess},
	}})
	if _, err := s.eng.Submit(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	assertJudgeBExecutions(t, s, 1)
}

func TestJudgeB_J3ExecuteThenLoseResponse(t *testing.T) {
	in := judgeBIntent("j3", Buy)
	s := newJudgeB(t, 3, map[OrderID][]FaultStep{in.ID: {
		{Mode: FaultExecuteThenLoseResponse}, {Mode: FaultExecuteThenLoseResponse}, {Mode: FaultSuccess},
	}})
	if _, err := s.eng.Submit(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	assertJudgeBExecutions(t, s, 1)
}

func TestJudgeB_J4RepeatedUncertainFailures(t *testing.T) {
	in := judgeBIntent("j4", Buy)
	steps := make([]FaultStep, 7)
	for i := range steps {
		steps[i].Mode = FaultExecuteThenLoseResponse
	}
	steps[6].Mode = FaultSuccess
	s := newJudgeB(t, 7, map[OrderID][]FaultStep{in.ID: steps})
	if _, err := s.eng.Submit(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	assertJudgeBExecutions(t, s, 1)
}

func TestJudgeB_J5RetryReconcileRace(t *testing.T) {
	in := judgeBIntent("j5", Buy)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	s := newJudgeB(t, 1, map[OrderID][]FaultStep{in.ID: {
		{Mode: FaultBeforeProcessing},
		{Mode: FaultSuccess, Entered: entered, Release: release},
		{Mode: FaultSuccess, Entered: entered, Release: release},
	}})
	if _, err := s.eng.Submit(context.Background(), in); !errors.Is(err, ErrRecoveryExhausted) {
		t.Fatalf("initial err=%v", err)
	}
	errCh := make(chan error, 2)
	go func() { _, err := s.eng.Retry(context.Background(), in.ID); errCh <- err }()
	go func() { errCh <- s.eng.ReconcileAll(context.Background()) }()
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("requests did not race at venue")
		}
	}
	close(release)
	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
	}
	assertJudgeBExecutions(t, s, 1)
}

func TestJudgeB_J6RecoveryStorm(t *testing.T) {
	const n = 96
	in := judgeBIntent("j6", Buy)
	steps := make([]FaultStep, n+1)
	steps[0].Mode = FaultBeforeProcessing
	for i := 1; i < len(steps); i++ {
		steps[i].Mode = FaultSuccess
	}
	s := newJudgeB(t, 1, map[OrderID][]FaultStep{in.ID: steps})
	if _, err := s.eng.Submit(context.Background(), in); !errors.Is(err, ErrRecoveryExhausted) {
		t.Fatalf("initial err=%v", err)
	}
	start := make(chan struct{})
	errCh := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; _, err := s.eng.Retry(context.Background(), in.ID); errCh <- err }()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	assertJudgeBExecutions(t, s, 1)
}

func TestJudgeB_J7LegitimateIdenticalTrades(t *testing.T) {
	s := newJudgeB(t, 2, nil)
	for _, id := range []string{"j7-a", "j7-b"} {
		if _, err := s.eng.Submit(context.Background(), judgeBIntent(id, Buy)); err != nil {
			t.Fatal(err)
		}
	}
	assertJudgeBExecutions(t, s, 2)
}

func TestJudgeB_J8BuyThenSell(t *testing.T) {
	s := newJudgeB(t, 2, nil)
	if _, err := s.eng.Submit(context.Background(), judgeBIntent("j8-buy", Buy)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.eng.Submit(context.Background(), judgeBIntent("j8-sell", Sell)); err != nil {
		t.Fatal(err)
	}
	assertJudgeBExecutions(t, s, 2)
}

func TestJudgeB_J9ManyIndependentOrders(t *testing.T) {
	const n = 128
	plans := make(map[OrderID][]FaultStep, n)
	for i := 0; i < n; i++ {
		id := OrderID(fmt.Sprintf("j9-%03d", i))
		if i%3 == 0 {
			plans[id] = []FaultStep{{Mode: FaultBeforeProcessing}, {Mode: FaultSuccess}}
		} else if i%3 == 1 {
			plans[id] = []FaultStep{{Mode: FaultExecuteThenLoseResponse}, {Mode: FaultSuccess}}
		}
	}
	s := newJudgeB(t, 3, plans)
	errCh := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("j9-%03d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.eng.Submit(context.Background(), judgeBIntent(id, Buy))
			errCh <- err
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	assertJudgeBExecutions(t, s, n)
}

func TestJudgeB_J10SameIntentReplay(t *testing.T) {
	const n = 64
	s := newJudgeB(t, 2, nil)
	in := judgeBIntent("j10", Buy)
	start := make(chan struct{})
	errCh := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; _, err := s.eng.Submit(context.Background(), in); errCh <- err }()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	assertJudgeBExecutions(t, s, 1)
}

func TestJudgeB_J12HighContentionStress(t *testing.T) {
	const rounds = 250
	s := newJudgeB(t, 1, nil)
	for r := 0; r < rounds; r++ {
		in := judgeBIntent(fmt.Sprintf("j12-%03d", r), Buy)
		if _, _, err := s.st.Create(in); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); _, _ = s.eng.Retry(context.Background(), in.ID) }()
		}
		wg.Wait()
	}
	assertJudgeBExecutions(t, s, rounds)
}

func TestJudgeB_J13RetryBoundednessAndJ15ErrorIntegrity(t *testing.T) {
	in := judgeBIntent("never", Buy)
	steps := make([]FaultStep, 20)
	for i := range steps {
		steps[i].Mode = FaultBeforeProcessing
	}
	s := newJudgeB(t, 3, map[OrderID][]FaultStep{in.ID: steps})
	started := time.Now()
	_, err := s.eng.Submit(context.Background(), in)
	if !errors.Is(err, ErrRecoveryExhausted) || !errors.Is(err, ErrBeforeProcessing) {
		t.Fatalf("err=%v", err)
	}
	if time.Since(started) > time.Second {
		t.Fatalf("recovery took %v", time.Since(started))
	}
	if got := s.ex.RequestCount(in.ID); got != 3 {
		t.Fatalf("requests=%d, want 3", got)
	}
	rec, getErr := s.st.Get(in.ID)
	if getErr != nil || rec.Execution != nil || rec.State == StateExecuted {
		t.Fatalf("record=%+v err=%v", rec, getErr)
	}
	assertJudgeBExecutions(t, s, 0)
}

func TestJudgeB_J14GoroutineStability(t *testing.T) {
	const n = 200
	plans := make(map[OrderID][]FaultStep, n)
	for i := 0; i < n; i++ {
		id := OrderID(fmt.Sprintf("leak-%03d", i))
		plans[id] = []FaultStep{{Mode: FaultBeforeProcessing}}
	}
	s := newJudgeB(t, 1, plans)
	runtime.GC()
	base := runtime.NumGoroutine()
	for i := 0; i < n; i++ {
		_, _ = s.eng.Submit(context.Background(), judgeBIntent(fmt.Sprintf("leak-%03d", i), Buy))
	}
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	if delta := runtime.NumGoroutine() - base; delta > 8 {
		t.Fatalf("goroutine growth=%d", delta)
	}
}

// Candidate-specific: a normal request timeout is ambiguous, even when a
// venue adapter does not wrap it in DeliveryError.
type timeoutAfterExecutionVenue struct {
	mu    sync.Mutex
	execs map[OrderID]Execution
	calls int
}

func (v *timeoutAfterExecutionVenue) Place(_ context.Context, in Intent) (Execution, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.calls++
	if _, ok := v.execs[in.ID]; !ok {
		v.execs[in.ID] = Execution{ExchangeOrderID: "timeout-exec", Intent: in, ExecutedAt: time.Now()}
	}
	return Execution{}, context.DeadlineExceeded
}

func (v *timeoutAfterExecutionVenue) Lookup(_ context.Context, id OrderID) (Execution, bool, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	exec, ok := v.execs[id]
	return exec, ok, nil
}

func TestJudgeB_RequestTimeoutIsMarkedUncertain(t *testing.T) {
	st := NewOrderStore()
	venue := &timeoutAfterExecutionVenue{execs: make(map[OrderID]Execution)}
	eng, err := NewEngine(st, venue, EngineConfig{AttemptsPerRecovery: 2, ReconcileWorkers: 1})
	if err != nil {
		t.Fatal(err)
	}
	in := judgeBIntent("generic-timeout", Buy)
	if _, err := eng.Submit(context.Background(), in); !errors.Is(err, ErrRecoveryExhausted) {
		t.Fatalf("submit err=%v", err)
	}
	rec, err := st.Get(in.ID)
	if err != nil {
		t.Fatal(err)
	}
	venue.mu.Lock()
	committed := len(venue.execs)
	venue.mu.Unlock()
	if rec.State != StateUncertain || !rec.UncertaintyObserved {
		t.Fatalf("executed-but-timed-out request recorded as state=%s uncertainty=%v while venue executions=%d", rec.State, rec.UncertaintyObserved, committed)
	}
	if _, err := eng.Reconcile(context.Background(), in.ID); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	venue.mu.Lock()
	count := len(venue.execs)
	venue.mu.Unlock()
	if count != 1 {
		t.Fatalf("economic executions=%d, want 1", count)
	}
}

// Candidate-specific design-risk probe: recreating a strategy with the same
// instance namespace resets its counter, so a later legitimate trade aliases
// the first. The caller can avoid this only by persisting/changing namespaces.
func TestJudgeB_StrategyRestartIdentityCollision(t *testing.T) {
	s := newJudgeB(t, 2, nil)
	firstStrategy, _ := NewStrategy("restart")
	secondStrategy, _ := NewStrategy("restart")
	first, _ := firstStrategy.Intent("BTCUSDT", Buy, 10)
	second, _ := secondStrategy.Intent("BTCUSDT", Buy, 10)
	if first.ID != second.ID {
		t.Skip("identity namespaces did not collide")
	}
	if _, err := s.eng.Submit(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	if _, err := s.eng.Submit(context.Background(), second); err != nil {
		t.Fatal(err)
	}
	if got := s.ex.ExecutionCount(); got != 2 {
		t.Fatalf("two post-restart logical trades produced %d execution(s); IDs=%q/%q", got, first.ID, second.ID)
	}
}
