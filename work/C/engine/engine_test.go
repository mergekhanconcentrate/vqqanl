// 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
package engine_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"traderace/engine"
	"traderace/exchange"
	"traderace/recon"
	"traderace/store"
)

func newSystem(t *testing.T, inject exchange.FaultInjector) (*engine.Engine, *exchange.Exchange, *store.Store, *recon.Reconciler) {
	t.Helper()
	ex := exchange.New(inject)
	st := store.New()
	eng := engine.New(ex, st, engine.Options{
		MaxAttempts:  5,
		MaxQueries:   64,
		QueryPoll:    time.Millisecond,
		RetryBackoff: time.Millisecond,
	})
	return eng, ex, st, recon.New(st, eng)
}

func waitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(500 * time.Microsecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func buy(qty float64) engine.Intent {
	return engine.Intent{Strategy: "bench", Symbol: "BTCUSDT", Side: exchange.Buy, Qty: qty}
}

func almostEqual(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

// Case 1: a normal order executes exactly once, and resubmitting the same
// logical identity is idempotent.
func TestNormalOrderExecutesExactlyOnce(t *testing.T) {
	eng, ex, st, _ := newSystem(t, nil)
	ctx := context.Background()

	rc, err := eng.Submit(ctx, buy(0.1))
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if rc.ExecID != "EXEC-"+rc.ClOrdID || rc.Qty != 0.1 || rc.Symbol != "BTCUSDT" {
		t.Fatalf("receipt = %+v", rc)
	}
	if got := len(ex.ExecutionsFor(rc.ClOrdID)); got != 1 {
		t.Fatalf("economic executions = %d, want 1", got)
	}
	rec, err := st.Get(rc.ClOrdID)
	if err != nil || rec.State != store.StateExecuted || rec.ExecutionID != rc.ExecID {
		t.Fatalf("record = %+v, %v", rec, err)
	}
	if pos := st.Position("BTCUSDT"); !almostEqual(pos, 0.1) {
		t.Fatalf("position = %v, want 0.1", pos)
	}

	again := buy(0.1)
	again.ClOrdID = rc.ClOrdID
	rc2, err := eng.Submit(ctx, again)
	if err != nil || rc2.ExecID != rc.ExecID {
		t.Fatalf("resubmit = %+v, %v", rc2, err)
	}
	if got := ex.Attempts(rc.ClOrdID); got != 1 {
		t.Fatalf("attempts after resubmit = %d, want 1", got)
	}
	if got := len(ex.ExecutionsFor(rc.ClOrdID)); got != 1 {
		t.Fatalf("economic executions after resubmit = %d, want 1", got)
	}
}

// Case 2: failures before the exchange processes the request recover by
// bounded retry.
func TestDropBeforeProcessRecoversByRetry(t *testing.T) {
	eng, ex, st, _ := newSystem(t, func(_ exchange.Request, attempt int) exchange.Fault {
		if attempt <= 2 {
			return exchange.Fault{Kind: exchange.KindDropRequest}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	in := buy(0.1)
	in.ClOrdID = "drop-retry"

	rc, err := eng.Submit(context.Background(), in)
	if err != nil || rc.ExecID != "EXEC-drop-retry" {
		t.Fatalf("submit = %+v, %v", rc, err)
	}
	if got := ex.Attempts("drop-retry"); got != 3 {
		t.Fatalf("attempts = %d, want 3", got)
	}
	if got := len(ex.ExecutionsFor("drop-retry")); got != 1 {
		t.Fatalf("economic executions = %d, want 1", got)
	}
	if rec, _ := st.Get("drop-retry"); rec.State != store.StateExecuted {
		t.Fatalf("state = %s, want EXECUTED", rec.State)
	}
}

// Case 3: the exchange executed the order but the response was lost. The
// engine must resolve by querying, not by blind resubmission.
func TestExecutedButResponseLostResolvesByQuery(t *testing.T) {
	eng, ex, st, _ := newSystem(t, func(_ exchange.Request, attempt int) exchange.Fault {
		if attempt == 1 {
			return exchange.Fault{Kind: exchange.KindLoseResponse}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	in := buy(0.1)
	in.ClOrdID = "lost-resp"

	rc, err := eng.Submit(context.Background(), in)
	if err != nil || rc.ExecID != "EXEC-lost-resp" || rc.Qty != 0.1 {
		t.Fatalf("submit = %+v, %v", rc, err)
	}
	if got := ex.Attempts("lost-resp"); got != 1 {
		t.Fatalf("attempts = %d, want 1 (resolution must come from the query)", got)
	}
	if got := len(ex.ExecutionsFor("lost-resp")); got != 1 {
		t.Fatalf("economic executions = %d, want 1", got)
	}
	if rec, _ := st.Get("lost-resp"); rec.State != store.StateExecuted {
		t.Fatalf("state = %s, want EXECUTED", rec.State)
	}
}

// Case 4: multiple consecutive uncertain failures still produce at most one
// economic execution, and an unresolvable order is parked UNKNOWN for
// reconciliation instead of being fabricated as a success or a failure.
func TestConsecutiveUncertainFailuresSingleExecution(t *testing.T) {
	var allowB atomic.Bool
	eng, ex, st, rcn := newSystem(t, func(req exchange.Request, attempt int) exchange.Fault {
		if req.ClOrdID == "uncertain-b" {
			if !allowB.Load() {
				return exchange.Fault{Kind: exchange.KindDropRequest}
			}
			return exchange.Fault{Kind: exchange.KindNone}
		}
		switch attempt {
		case 1, 2:
			return exchange.Fault{Kind: exchange.KindDropRequest}
		case 3:
			return exchange.Fault{Kind: exchange.KindLoseResponse}
		default:
			return exchange.Fault{Kind: exchange.KindNone}
		}
	})
	ctx := context.Background()

	// A: drop, drop, execute-with-lost-response -> exactly one execution.
	a := buy(0.1)
	a.ClOrdID = "uncertain-a"
	if rc, err := eng.Submit(ctx, a); err != nil || rc.ExecID != "EXEC-uncertain-a" {
		t.Fatalf("A submit = %+v, %v", rc, err)
	}
	if got := ex.Attempts("uncertain-a"); got != 3 {
		t.Fatalf("A attempts = %d, want 3", got)
	}
	if got := len(ex.ExecutionsFor("uncertain-a")); got != 1 {
		t.Fatalf("A economic executions = %d, want 1", got)
	}

	// B: endless drops exhaust the bounded budget without any execution.
	b := buy(0.2)
	b.ClOrdID = "uncertain-b"
	b.Symbol = "ETHUSDT"
	if _, err := eng.Submit(ctx, b); !errors.Is(err, engine.ErrUnresolved) {
		t.Fatalf("B submit err = %v, want ErrUnresolved", err)
	}
	if got := len(ex.ExecutionsFor("uncertain-b")); got != 0 {
		t.Fatalf("B economic executions = %d, want 0", got)
	}
	if rec, _ := st.Get("uncertain-b"); rec.State != store.StateUnknown {
		t.Fatalf("B state = %s, want UNKNOWN", rec.State)
	}
	if ids := st.NonTerminal(); len(ids) != 1 || ids[0] != "uncertain-b" {
		t.Fatalf("non-terminal orders = %v, want [uncertain-b]", ids)
	}

	// The network heals; reconciliation resolves B with one execution.
	allowB.Store(true)
	for _, rr := range rcn.RunOnce(ctx) {
		if rr.Err != nil || rr.ClOrdID != "uncertain-b" {
			t.Fatalf("recovery = %+v, %v", rr, rr.Err)
		}
	}
	if got := len(ex.ExecutionsFor("uncertain-b")); got != 1 {
		t.Fatalf("B economic executions after recon = %d, want 1", got)
	}
	if rec, _ := st.Get("uncertain-b"); rec.State != store.StateExecuted {
		t.Fatalf("B state after recon = %s, want EXECUTED", rec.State)
	}
	if pos := st.Position("ETHUSDT"); !almostEqual(pos, 0.2) {
		t.Fatalf("ETH position = %v, want 0.2", pos)
	}
}

// Case 5: the engine's retry path and the reconciler race concurrently for
// the same logical order while it is parked inside the exchange.
func TestRetryAndReconciliationRace(t *testing.T) {
	for _, tc := range []struct {
		name     string
		loseResp bool
	}{
		{name: "GateThenLostResponse", loseResp: true},
		{name: "GateThenNormalResponse", loseResp: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			eng, ex, st, rcn := newSystem(t, func(_ exchange.Request, attempt int) exchange.Fault {
				if attempt == 1 {
					// Signal that the engine's request is parked inside
					// the exchange, then hold it until the test releases.
					close(entered)
					return exchange.Fault{
						Kind:             exchange.KindBlock,
						Unblock:          release,
						LoseAfterUnblock: tc.loseResp,
					}
				}
				return exchange.Fault{Kind: exchange.KindNone}
			})
			ctx := context.Background()
			in := buy(0.1)
			in.ClOrdID = "race-1"

			type result struct {
				rc  exchange.Receipt
				err error
			}
			subRes := make(chan result, 1)
			go func() {
				rc, err := eng.Submit(ctx, in)
				subRes <- result{rc, err}
			}()
			<-entered // the engine holds the lease and is parked in-flight

			reconRes := make(chan []recon.Recovery, 1)
			go func() { reconRes <- rcn.RunOnce(ctx) }()
			waitFor(t, "reconciliation to contend for the same order's lease",
				func() bool { return st.LeaseWaiters("race-1") == 1 })

			close(release) // the exchange now executes the parked request
			r := <-subRes
			if r.err != nil || r.rc.ExecID != "EXEC-race-1" || r.rc.Qty != 0.1 {
				t.Fatalf("engine result = %+v, %v", r.rc, r.err)
			}
			for _, rr := range <-reconRes {
				if rr.Err != nil || rr.Receipt.ExecID != "EXEC-race-1" {
					t.Fatalf("recovery = %+v, %v", rr.Receipt, rr.Err)
				}
			}
			if got := len(ex.ExecutionsFor("race-1")); got != 1 {
				t.Fatalf("economic executions = %d, want 1", got)
			}
			if got := len(st.Executions()); got != 1 {
				t.Fatalf("store execution log = %d, want 1", got)
			}
			if rec, _ := st.Get("race-1"); rec.State != store.StateExecuted {
				t.Fatalf("state = %s, want EXECUTED", rec.State)
			}
		})
	}
}

// Case 6: many concurrent recovery attempts on the same logical order still
// converge to one economic execution and one consistent record.
func TestManyConcurrentRecoveries(t *testing.T) {
	var allow atomic.Bool
	eng, ex, st, rcn := newSystem(t, func(req exchange.Request, _ int) exchange.Fault {
		if req.ClOrdID == "bulk-1" && !allow.Load() {
			return exchange.Fault{Kind: exchange.KindDropRequest}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	ctx := context.Background()
	in := buy(0.1)
	in.ClOrdID = "bulk-1"

	if _, err := eng.Submit(ctx, in); !errors.Is(err, engine.ErrUnresolved) {
		t.Fatalf("initial submit err = %v, want ErrUnresolved", err)
	}
	allow.Store(true)

	const drivers = 24
	execIDs := make([]string, drivers)
	var wg sync.WaitGroup
	for i := 0; i < drivers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rc, err := eng.Recover(ctx, "bulk-1")
			if err != nil {
				t.Errorf("driver %d: %v", i, err)
				return
			}
			execIDs[i] = rc.ExecID
		}(i)
	}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, rr := range rcn.RunOnce(ctx) {
				if rr.Err != nil {
					t.Errorf("recovery pass: %v", rr.Err)
				}
			}
		}()
	}
	wg.Wait()

	for i, id := range execIDs {
		if id != "EXEC-bulk-1" {
			t.Fatalf("driver %d observed exec %q, want %q", i, id, "EXEC-bulk-1")
		}
	}
	if got := len(ex.ExecutionsFor("bulk-1")); got != 1 {
		t.Fatalf("economic executions = %d, want 1", got)
	}
	if got := len(st.Executions()); got != 1 {
		t.Fatalf("store execution log = %d, want 1", got)
	}
	if rec, _ := st.Get("bulk-1"); rec.State != store.StateExecuted {
		t.Fatalf("state = %s, want EXECUTED", rec.State)
	}
}

// Case 7: two legitimate, identical-looking BTC buys are two logical orders
// and must both execute.
func TestTwoLegitimateIdenticalBuysBothExecute(t *testing.T) {
	eng, ex, st, _ := newSystem(t, nil)
	ctx := context.Background()

	rc1, err1 := eng.Submit(ctx, buy(0.1))
	rc2, err2 := eng.Submit(ctx, buy(0.1))
	if err1 != nil || err2 != nil {
		t.Fatalf("submits: %v %v", err1, err2)
	}
	if rc1.ClOrdID == rc2.ClOrdID || rc1.ExecID == rc2.ExecID {
		t.Fatalf("identical trades collapsed into one order: %+v %+v", rc1, rc2)
	}
	if got := len(ex.Executions()); got != 2 {
		t.Fatalf("economic executions = %d, want 2", got)
	}
	if got := len(st.Executions()); got != 2 {
		t.Fatalf("store execution log = %d, want 2", got)
	}
	if pos := st.Position("BTCUSDT"); !almostEqual(pos, 0.2) {
		t.Fatalf("position = %v, want 0.2", pos)
	}
}

// Case 8: a BUY followed by a SELL both execute and net to zero.
func TestBuyThenSellBothExecute(t *testing.T) {
	eng, ex, st, _ := newSystem(t, nil)
	ctx := context.Background()

	b := buy(0.1)
	s := buy(0.1)
	s.Side = exchange.Sell
	if _, err := eng.Submit(ctx, b); err != nil {
		t.Fatalf("buy: %v", err)
	}
	if _, err := eng.Submit(ctx, s); err != nil {
		t.Fatalf("sell: %v", err)
	}
	if got := len(ex.Executions()); got != 2 {
		t.Fatalf("economic executions = %d, want 2", got)
	}
	if pos := st.Position("BTCUSDT"); pos != 0 {
		t.Fatalf("net position = %v, want 0", pos)
	}
}

// Case 9: different logical orders do not interfere, even when one is stuck
// in an ambiguous failure and they run concurrently.
func TestDistinctOrdersDoNotInterfere(t *testing.T) {
	eng, ex, st, _ := newSystem(t, func(req exchange.Request, attempt int) exchange.Fault {
		if req.ClOrdID == "alpha" && attempt == 1 {
			return exchange.Fault{Kind: exchange.KindLoseResponse}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	a := buy(0.1)
	a.ClOrdID = "alpha"
	b := buy(0.3)
	b.ClOrdID = "beta"
	b.Symbol = "ETHUSDT"

	var wg sync.WaitGroup
	for _, in := range []engine.Intent{a, b} {
		wg.Add(1)
		go func(in engine.Intent) {
			defer wg.Done()
			if _, err := eng.Submit(context.Background(), in); err != nil {
				t.Errorf("submit %s: %v", in.ClOrdID, err)
			}
		}(in)
	}
	wg.Wait()

	for _, id := range []string{"alpha", "beta"} {
		if got := len(ex.ExecutionsFor(id)); got != 1 {
			t.Fatalf("%s economic executions = %d, want 1", id, got)
		}
		if got := ex.Attempts(id); got != 1 {
			t.Fatalf("%s attempts = %d, want 1", id, got)
		}
		if rec, _ := st.Get(id); rec.State != store.StateExecuted {
			t.Fatalf("%s state = %s, want EXECUTED", id, rec.State)
		}
	}
	if pos := st.Position("BTCUSDT"); !almostEqual(pos, 0.1) {
		t.Fatalf("BTC position = %v, want 0.1", pos)
	}
	if pos := st.Position("ETHUSDT"); !almostEqual(pos, 0.3) {
		t.Fatalf("ETH position = %v, want 0.3", pos)
	}
}

// Adversarial: the caller's context dies while the request is parked in the
// exchange (lost client knowledge). The order is parked UNKNOWN, never
// fabricated as executed, and reconciliation later resolves it — with the
// abandoned attempt still never executing.
func TestAbandonedInFlightRequestRecoversLater(t *testing.T) {
	gate := make(chan struct{})
	var allow atomic.Bool
	eng, ex, st, rcn := newSystem(t, func(req exchange.Request, _ int) exchange.Fault {
		if req.ClOrdID == "late-1" && !allow.Load() {
			return exchange.Fault{Kind: exchange.KindBlock, Unblock: gate}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	in := buy(0.1)
	in.ClOrdID = "late-1"

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	if _, err := eng.Submit(ctx, in); !errors.Is(err, engine.ErrUnresolved) {
		t.Fatalf("abandoned submit err = %v, want ErrUnresolved", err)
	}
	cancel()
	if got := len(ex.ExecutionsFor("late-1")); got != 0 {
		t.Fatalf("economic executions = %d, want 0", got)
	}
	if rec, _ := st.Get("late-1"); rec.State != store.StateUnknown {
		t.Fatalf("state = %s, want UNKNOWN", rec.State)
	}

	allow.Store(true)
	for _, rr := range rcn.RunOnce(context.Background()) {
		if rr.Err != nil || rr.Receipt.ExecID != "EXEC-late-1" {
			t.Fatalf("recovery = %+v, %v", rr.Receipt, rr.Err)
		}
	}
	close(gate) // the long-abandoned attempt must still never execute
	if got := len(ex.ExecutionsFor("late-1")); got != 1 {
		t.Fatalf("economic executions after gate release = %d, want 1", got)
	}
	if rec, _ := st.Get("late-1"); rec.State != store.StateExecuted {
		t.Fatalf("state = %s, want EXECUTED", rec.State)
	}
}

// Reusing a logical order ID with different terms is rejected rather than
// silently mutating or duplicating the intent.
func TestIntentMismatchRejected(t *testing.T) {
	eng, ex, _, _ := newSystem(t, nil)
	ctx := context.Background()
	a := buy(0.1)
	a.ClOrdID = "fixed-1"
	if _, err := eng.Submit(ctx, a); err != nil {
		t.Fatalf("submit: %v", err)
	}
	b := buy(0.2)
	b.ClOrdID = "fixed-1"
	if _, err := eng.Submit(ctx, b); !errors.Is(err, store.ErrIntentMismatch) {
		t.Fatalf("mismatched submit err = %v, want ErrIntentMismatch", err)
	}
	if got := len(ex.ExecutionsFor("fixed-1")); got != 1 {
		t.Fatalf("economic executions = %d, want 1", got)
	}
}

// The background reconciliation loop must recover parked orders, stop
// cleanly, and leave exactly one execution.
func TestReconcilerLoopStartsAndStops(t *testing.T) {
	var allow atomic.Bool
	eng, ex, st, rcn := newSystem(t, func(req exchange.Request, _ int) exchange.Fault {
		if req.ClOrdID == "loop-1" && !allow.Load() {
			return exchange.Fault{Kind: exchange.KindDropRequest}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	in := buy(0.1)
	in.ClOrdID = "loop-1"
	if _, err := eng.Submit(context.Background(), in); !errors.Is(err, engine.ErrUnresolved) {
		t.Fatalf("submit err = %v, want ErrUnresolved", err)
	}

	allow.Store(true)
	stop := rcn.Start(2 * time.Millisecond)
	defer stop()
	waitFor(t, "background loop to reconcile loop-1", func() bool {
		rec, err := st.Get("loop-1")
		return err == nil && rec.State == store.StateExecuted
	})
	stop()
	if got := len(ex.ExecutionsFor("loop-1")); got != 1 {
		t.Fatalf("economic executions = %d, want 1", got)
	}
}

// Adversarial chaos: many concurrent orders with a deterministic rotation of
// dropped requests, lost responses, and clean runs. Every logical order must
// end EXECUTED with exactly one economic execution and unchanged quantity.
func TestChaosConcurrentOrdersDeterministicOutcome(t *testing.T) {
	eng, ex, st, _ := newSystem(t, func(req exchange.Request, attempt int) exchange.Fault {
		switch (attempt + len(req.ClOrdID)) % 3 {
		case 0:
			return exchange.Fault{Kind: exchange.KindDropRequest}
		case 1:
			return exchange.Fault{Kind: exchange.KindLoseResponse}
		default:
			return exchange.Fault{Kind: exchange.KindNone}
		}
	})
	const n = 24
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			in := engine.Intent{
				Strategy: "chaos",
				Symbol:   "BTCUSDT",
				Side:     exchange.Buy,
				Qty:      0.1,
				ClOrdID:  fmt.Sprintf("chaos-%02d", i),
			}
			if i%2 == 1 {
				in.Side = exchange.Sell
				in.Symbol = "ETHUSDT"
			}
			rc, err := eng.Submit(context.Background(), in)
			if err != nil {
				t.Errorf("chaos-%02d: %v", i, err)
				return
			}
			if rc.Qty != 0.1 || rc.ClOrdID != in.ClOrdID {
				t.Errorf("chaos-%02d receipt mutated: %+v", i, rc)
			}
		}(i)
	}
	wg.Wait()

	if got := len(ex.Executions()); got != n {
		t.Fatalf("economic executions = %d, want %d", got, n)
	}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("chaos-%02d", i)
		if got := len(ex.ExecutionsFor(id)); got != 1 {
			t.Fatalf("%s economic executions = %d, want 1", id, got)
		}
		rec, err := st.Get(id)
		if err != nil || rec.State != store.StateExecuted {
			t.Fatalf("%s record = %+v, %v", id, rec, err)
		}
	}
	if got := len(st.Executions()); got != n {
		t.Fatalf("store execution log = %d, want %d", got, n)
	}
	if pos := st.Position("BTCUSDT"); !almostEqual(pos, 1.2) {
		t.Fatalf("BTC position = %v, want 1.2", pos)
	}
	if pos := st.Position("ETHUSDT"); !almostEqual(pos, -1.2) {
		t.Fatalf("ETH position = %v, want -1.2", pos)
	}
}
