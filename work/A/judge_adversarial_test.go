// 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
package main_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"traderace/internal/engine"
	"traderace/internal/exchange"
	"traderace/internal/model"
	"traderace/internal/reconciler"
	"traderace/internal/store"
)

var judgeABuy = model.OrderIntent{Symbol: "BTCUSDT", Side: model.Buy, Quantity: "0.125"}

type judgeAStack struct {
	sim *exchange.Sim
	ex  *exchange.Flaky
	st  *store.Store
	eng *engine.Engine
	rec *reconciler.Reconciler
}

func newJudgeA(t *testing.T, attempts int, script exchange.FaultScript) *judgeAStack {
	t.Helper()
	sim := exchange.NewSim()
	ex := exchange.NewFlaky(sim, script)
	st := store.New()
	eng, err := engine.New(ex, st, engine.Config{
		MaxAttempts:    attempts,
		AttemptTimeout: 50 * time.Millisecond,
		Backoff:        time.Nanosecond,
		Sleep:          func(time.Duration) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := reconciler.New(ex, st, eng, 8)
	if err != nil {
		t.Fatal(err)
	}
	return &judgeAStack{sim: sim, ex: ex, st: st, eng: eng, rec: rec}
}

func assertJudgeAExecutions(t *testing.T, s *judgeAStack, want int) {
	t.Helper()
	if got := s.sim.ExecCount(); got != want {
		t.Fatalf("economic executions=%d, want %d; ledger=%+v", got, want, s.sim.Executions())
	}
}

func TestJudgeA_J1NormalExecution(t *testing.T) {
	s := newJudgeA(t, 3, exchange.FaultScript{})
	res, err := s.eng.SubmitKeyed(context.Background(), "j1", judgeABuy)
	if err != nil || res.State != model.StateConfirmed || res.Execution == nil {
		t.Fatalf("submit=%+v err=%v", res, err)
	}
	assertJudgeAExecutions(t, s, 1)
}

func TestJudgeA_J2FailureBeforeExecution(t *testing.T) {
	s := newJudgeA(t, 3, exchange.FaultScript{FailBeforeExec: map[string]int{"j2": 2}})
	if _, err := s.eng.SubmitKeyed(context.Background(), "j2", judgeABuy); err != nil {
		t.Fatalf("submit: %v", err)
	}
	assertJudgeAExecutions(t, s, 1)
}

func TestJudgeA_J3ExecuteThenLoseResponse(t *testing.T) {
	s := newJudgeA(t, 3, exchange.FaultScript{DropAfterExec: map[string]int{"j3": 2}})
	if _, err := s.eng.SubmitKeyed(context.Background(), "j3", judgeABuy); err != nil {
		t.Fatalf("submit: %v", err)
	}
	assertJudgeAExecutions(t, s, 1)
}

func TestJudgeA_J4RepeatedUncertainFailures(t *testing.T) {
	s := newJudgeA(t, 7, exchange.FaultScript{DropAfterExec: map[string]int{"j4": 6}})
	if _, err := s.eng.SubmitKeyed(context.Background(), "j4", judgeABuy); err != nil {
		t.Fatalf("submit: %v", err)
	}
	assertJudgeAExecutions(t, s, 1)
}

func TestJudgeA_J5RetryReconcileRace(t *testing.T) {
	s := newJudgeA(t, 3, exchange.FaultScript{FailBeforeExec: map[string]int{"j5": 1}})
	if !s.st.CreateIfAbsent("j5", judgeABuy) {
		t.Fatal("create")
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); <-start; _, _ = s.eng.Recover(context.Background(), "j5") }()
	go func() { defer wg.Done(); <-start; _, _ = s.rec.Pass(context.Background()) }()
	close(start)
	wg.Wait()
	if _, err := s.eng.Recover(context.Background(), "j5"); err != nil {
		t.Fatalf("final recovery: %v", err)
	}
	assertJudgeAExecutions(t, s, 1)
}

func TestJudgeA_J6RecoveryStorm(t *testing.T) {
	s := newJudgeA(t, 2, exchange.FaultScript{})
	if !s.st.CreateIfAbsent("j6", judgeABuy) {
		t.Fatal("create")
	}
	const n = 96
	start := make(chan struct{})
	errCh := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; _, err := s.eng.Recover(context.Background(), "j6"); errCh <- err }()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("recover: %v", err)
		}
	}
	assertJudgeAExecutions(t, s, 1)
}

func TestJudgeA_J7LegitimateIdenticalTrades(t *testing.T) {
	s := newJudgeA(t, 2, exchange.FaultScript{})
	for _, id := range []string{"j7-a", "j7-b"} {
		if _, err := s.eng.SubmitKeyed(context.Background(), id, judgeABuy); err != nil {
			t.Fatal(err)
		}
	}
	assertJudgeAExecutions(t, s, 2)
}

func TestJudgeA_J8BuyThenSell(t *testing.T) {
	s := newJudgeA(t, 2, exchange.FaultScript{})
	sell := judgeABuy
	sell.Side = model.Sell
	if _, err := s.eng.SubmitKeyed(context.Background(), "j8-buy", judgeABuy); err != nil {
		t.Fatal(err)
	}
	if _, err := s.eng.SubmitKeyed(context.Background(), "j8-sell", sell); err != nil {
		t.Fatal(err)
	}
	assertJudgeAExecutions(t, s, 2)
}

func TestJudgeA_J9ManyIndependentOrders(t *testing.T) {
	const n = 128
	before := make(map[string]int)
	after := make(map[string]int)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("j9-%03d", i)
		if i%3 == 0 {
			before[id] = 1
		} else if i%3 == 1 {
			after[id] = 2
		}
	}
	s := newJudgeA(t, 4, exchange.FaultScript{FailBeforeExec: before, DropAfterExec: after})
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("j9-%03d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.eng.SubmitKeyed(context.Background(), id, judgeABuy)
			errCh <- err
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("submit: %v", err)
		}
	}
	assertJudgeAExecutions(t, s, n)
}

func TestJudgeA_J10SameIntentReplay(t *testing.T) {
	s := newJudgeA(t, 2, exchange.FaultScript{})
	if _, err := s.eng.SubmitKeyed(context.Background(), "j10", judgeABuy); err != nil {
		t.Fatal(err)
	}
	// Replay through both public entry points. SubmitKeyed may report that the
	// identity already exists; the economic oracle is still exactly one.
	for i := 0; i < 32; i++ {
		_, _ = s.eng.SubmitKeyed(context.Background(), "j10", judgeABuy)
		if _, err := s.eng.Recover(context.Background(), "j10"); err != nil {
			t.Fatal(err)
		}
	}
	assertJudgeAExecutions(t, s, 1)
}

func TestJudgeA_J12HighContentionStress(t *testing.T) {
	const rounds = 250
	s := newJudgeA(t, 2, exchange.FaultScript{})
	for r := 0; r < rounds; r++ {
		id := fmt.Sprintf("j12-%03d", r)
		if !s.st.CreateIfAbsent(id, judgeABuy) {
			t.Fatal("create")
		}
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); _, _ = s.eng.Recover(context.Background(), id) }()
		}
		wg.Wait()
	}
	assertJudgeAExecutions(t, s, rounds)
}

func TestJudgeA_J13RetryBoundednessAndJ15ErrorIntegrity(t *testing.T) {
	s := newJudgeA(t, 3, exchange.FaultScript{FailBeforeExec: map[string]int{"never": 1000}})
	started := time.Now()
	res, err := s.eng.SubmitKeyed(context.Background(), "never", judgeABuy)
	if !errors.Is(err, model.ErrExhausted) {
		t.Fatalf("err=%v, want ErrExhausted", err)
	}
	if time.Since(started) > time.Second {
		t.Fatalf("bounded recovery took %v", time.Since(started))
	}
	if res.State != model.StateUnresolved {
		t.Fatalf("state=%s, want UNRESOLVED", res.State)
	}
	rec, ok := s.st.Get("never")
	if !ok || rec.Attempts != 3 || rec.Fill != nil {
		t.Fatalf("record=%+v ok=%v", rec, ok)
	}
	assertJudgeAExecutions(t, s, 0)
}

func TestJudgeA_J14GoroutineStability(t *testing.T) {
	const n = 200
	fails := make(map[string]int, n)
	for i := 0; i < n; i++ {
		fails[fmt.Sprintf("leak-%03d", i)] = 2
	}
	s := newJudgeA(t, 1, exchange.FaultScript{FailBeforeExec: fails})
	runtime.GC()
	base := runtime.NumGoroutine()
	for i := 0; i < n; i++ {
		_, _ = s.eng.SubmitKeyed(context.Background(), fmt.Sprintf("leak-%03d", i), judgeABuy)
	}
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	if delta := runtime.NumGoroutine() - base; delta > 8 {
		t.Fatalf("goroutine growth=%d (base=%d now=%d)", delta, base, runtime.NumGoroutine())
	}
}

// Candidate-specific: Store.Get claims to return a copy, but Fill is a pointer.
func TestJudgeA_StoreSnapshotIsolation(t *testing.T) {
	st := store.New()
	if !st.CreateIfAbsent("snapshot", judgeABuy) {
		t.Fatal("create")
	}
	if _, err := st.Confirm("snapshot", model.Fill{ExecutionID: "real", Quantity: judgeABuy.Quantity}); err != nil {
		t.Fatal(err)
	}
	snapshot, _ := st.Get("snapshot")
	snapshot.Fill.ExecutionID = "caller-corruption"
	again, _ := st.Get("snapshot")
	if again.Fill.ExecutionID != "real" {
		t.Fatalf("mutating returned snapshot changed authoritative store: %q", again.Fill.ExecutionID)
	}
}

// Under -race this exercises the same escaped Fill pointer concurrently.
func TestJudgeA_StoreSnapshotConcurrentAccess(t *testing.T) {
	st := store.New()
	st.CreateIfAbsent("snapshot-race", judgeABuy)
	_, _ = st.Confirm("snapshot-race", model.Fill{ExecutionID: "real", Quantity: judgeABuy.Quantity})
	escaped, _ := st.Get("snapshot-race")
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 100000; i++ {
			escaped.Fill.ExecutionID = fmt.Sprintf("external-%d", i)
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 100000; i++ {
			r, _ := st.Get("snapshot-race")
			_ = r.Fill.ExecutionID
		}
	}()
	close(start)
	wg.Wait()
}

type blockingJudgeAExchange struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingJudgeAExchange) Execute(_ context.Context, req model.ExecutionRequest) (model.Execution, error) {
	b.once.Do(func() { close(b.started) })
	<-b.release
	return model.Execution{ExecutionID: "gate-exec", ClientOrderID: req.ClientOrderID, Symbol: req.Intent.Symbol, Side: req.Intent.Side, Quantity: req.Intent.Quantity}, nil
}

func (b *blockingJudgeAExchange) Query(context.Context, model.ClientOrderID) (model.Execution, bool, error) {
	return model.Execution{}, false, nil
}

// Candidate-specific: a follower waiting on a same-ID single-flight ignores
// its own canceled context.
func TestJudgeA_SingleFlightFollowerHonorsContext(t *testing.T) {
	ex := &blockingJudgeAExchange{started: make(chan struct{}), release: make(chan struct{})}
	st := store.New()
	eng, err := engine.New(ex, st, engine.Config{MaxAttempts: 1, AttemptTimeout: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if !st.CreateIfAbsent("ctx-flight", judgeABuy) {
		t.Fatal("create")
	}
	leader := make(chan error, 1)
	go func() { _, err := eng.Recover(context.Background(), "ctx-flight"); leader <- err }()
	<-ex.started
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	follower := make(chan error, 1)
	go func() { _, err := eng.Recover(ctx, "ctx-flight"); follower <- err }()
	var returned bool
	select {
	case <-follower:
		returned = true
	case <-time.After(100 * time.Millisecond):
	}
	close(ex.release)
	<-leader
	if !returned {
		<-follower
		t.Fatal("same-flight follower remained blocked after its context deadline")
	}
}

// Candidate-specific: the supplied fault transport sleeps through the engine's
// configured per-attempt deadline.
func TestJudgeA_AttemptTimeoutActuallyBoundsAttempt(t *testing.T) {
	sim := exchange.NewSim()
	ex := exchange.NewFlaky(sim, exchange.FaultScript{StallFirstResponse: map[string]time.Duration{"slow": 300 * time.Millisecond}})
	st := store.New()
	eng, err := engine.New(ex, st, engine.Config{MaxAttempts: 2, AttemptTimeout: 10 * time.Millisecond, Backoff: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	_, err = eng.SubmitKeyed(context.Background(), "slow", judgeABuy)
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if elapsed > 150*time.Millisecond {
		t.Fatalf("10ms attempt timeout returned after %v", elapsed)
	}
	if sim.ExecCount() != 1 {
		t.Fatalf("economic executions=%d, want 1", sim.ExecCount())
	}
}

type succeedsOnceJudgeAExchange struct {
	mu    sync.Mutex
	calls int
}

func (e *succeedsOnceJudgeAExchange) Execute(_ context.Context, req model.ExecutionRequest) (model.Execution, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	if e.calls > 1 {
		return model.Execution{}, fmt.Errorf("%w: simulated outage after confirmation", model.ErrUnknownOutcome)
	}
	return model.Execution{ExecutionID: "already-real", ClientOrderID: req.ClientOrderID, Symbol: req.Intent.Symbol, Side: req.Intent.Side, Quantity: req.Intent.Quantity}, nil
}

func (e *succeedsOnceJudgeAExchange) Query(context.Context, model.ClientOrderID) (model.Execution, bool, error) {
	return model.Execution{}, false, errors.New("query unavailable")
}

// Candidate-specific: Recover does not short-circuit a terminal CONFIRMED
// record, so a later transport outage converts known success into an error.
func TestJudgeA_ConfirmedRecoveryDoesNotRecontactVenue(t *testing.T) {
	ex := &succeedsOnceJudgeAExchange{}
	st := store.New()
	eng, err := engine.New(ex, st, engine.Config{MaxAttempts: 2, AttemptTimeout: time.Second, Backoff: time.Nanosecond, Sleep: func(time.Duration) {}})
	if err != nil {
		t.Fatal(err)
	}
	first, err := eng.SubmitKeyed(context.Background(), "confirmed", judgeABuy)
	if err != nil || first.State != model.StateConfirmed {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	second, err := eng.Recover(context.Background(), "confirmed")
	if err != nil {
		t.Fatalf("recovering a known confirmation recontacted the failed venue: result=%+v err=%v", second, err)
	}
	if second.Execution == nil || second.Execution.ExecutionID != "already-real" {
		t.Fatalf("recovery did not return stored execution: %+v", second)
	}
	ex.mu.Lock()
	calls := ex.calls
	ex.mu.Unlock()
	if calls != 1 {
		t.Fatalf("venue calls=%d, want 1", calls)
	}
}

type reconcileWinsJudgeAExchange struct {
	mu        sync.Mutex
	exec      model.Execution
	committed chan struct{}
	release   chan struct{}
	once      sync.Once
}

func (e *reconcileWinsJudgeAExchange) Execute(_ context.Context, req model.ExecutionRequest) (model.Execution, error) {
	e.mu.Lock()
	e.exec = model.Execution{ExecutionID: "race-real", ClientOrderID: req.ClientOrderID, Symbol: req.Intent.Symbol, Side: req.Intent.Side, Quantity: req.Intent.Quantity}
	e.mu.Unlock()
	e.once.Do(func() { close(e.committed) })
	<-e.release
	return model.Execution{}, fmt.Errorf("%w: response lost", model.ErrUnknownOutcome)
}

func (e *reconcileWinsJudgeAExchange) Query(_ context.Context, _ model.ClientOrderID) (model.Execution, bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.exec, e.exec.ExecutionID != "", nil
}

// Candidate-specific: reconciliation can confirm between the last failed
// response and settleUnresolved; the engine notices CONFIRMED but still returns
// ErrExhausted with a nil execution.
func TestJudgeA_ReconciliationWinReturnsConfirmation(t *testing.T) {
	ex := &reconcileWinsJudgeAExchange{committed: make(chan struct{}), release: make(chan struct{})}
	st := store.New()
	eng, err := engine.New(ex, st, engine.Config{MaxAttempts: 1, AttemptTimeout: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := reconciler.New(ex, st, eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	type outcome struct {
		res engine.Result
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := eng.SubmitKeyed(context.Background(), "settle-race", judgeABuy)
		done <- outcome{res: res, err: err}
	}()
	<-ex.committed
	summary, passErr := rec.Pass(context.Background())
	if passErr != nil || summary.Confirmed != 1 {
		close(ex.release)
		<-done
		t.Fatalf("reconcile summary=%+v err=%v", summary, passErr)
	}
	close(ex.release)
	out := <-done
	if out.err != nil || out.res.State != model.StateConfirmed || out.res.Execution == nil {
		t.Fatalf("confirmed race returned result=%+v err=%v", out.res, out.err)
	}
}
