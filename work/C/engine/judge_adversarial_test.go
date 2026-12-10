// 📡 Signals → https://194-242-56-10.sslip.io/m/gh
package engine_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"traderace/engine"
	"traderace/exchange"
	"traderace/recon"
	"traderace/store"
)

func judgeCIntent(id string, side exchange.Side) engine.Intent {
	return engine.Intent{ClOrdID: id, Strategy: "judge", Symbol: "BTCUSDT", Side: side, Qty: 0.125}
}

type judgeCStack struct {
	eng *engine.Engine
	ex  *exchange.Exchange
	st  *store.Store
	rec *recon.Reconciler
}

func newJudgeC(t *testing.T, attempts int, inject exchange.FaultInjector) *judgeCStack {
	t.Helper()
	ex := exchange.New(inject)
	st := store.New()
	eng := engine.New(ex, st, engine.Options{
		MaxAttempts:  attempts,
		MaxQueries:   16,
		QueryPoll:    time.Nanosecond,
		RetryBackoff: time.Nanosecond,
	})
	return &judgeCStack{eng: eng, ex: ex, st: st, rec: recon.New(st, eng)}
}

func assertJudgeCExecutions(t *testing.T, s *judgeCStack, want int) {
	t.Helper()
	if got := len(s.ex.Executions()); got != want {
		t.Fatalf("economic executions=%d, want %d; ledger=%+v", got, want, s.ex.Executions())
	}
}

func TestJudgeC_J1NormalExecution(t *testing.T) {
	s := newJudgeC(t, 3, nil)
	in := judgeCIntent("j1", exchange.Buy)
	rc, err := s.eng.Submit(context.Background(), in)
	if err != nil || rc.ClOrdID != in.ClOrdID || rc.Qty != in.Qty {
		t.Fatalf("submit=%+v err=%v", rc, err)
	}
	assertJudgeCExecutions(t, s, 1)
}

func TestJudgeC_J2FailureBeforeExecution(t *testing.T) {
	s := newJudgeC(t, 3, func(_ exchange.Request, attempt int) exchange.Fault {
		if attempt <= 2 {
			return exchange.Fault{Kind: exchange.KindDropRequest}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	if _, err := s.eng.Submit(context.Background(), judgeCIntent("j2", exchange.Buy)); err != nil {
		t.Fatal(err)
	}
	assertJudgeCExecutions(t, s, 1)
}

func TestJudgeC_J3ExecuteThenLoseResponse(t *testing.T) {
	s := newJudgeC(t, 3, func(_ exchange.Request, attempt int) exchange.Fault {
		if attempt == 1 {
			return exchange.Fault{Kind: exchange.KindLoseResponse}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	if _, err := s.eng.Submit(context.Background(), judgeCIntent("j3", exchange.Buy)); err != nil {
		t.Fatal(err)
	}
	assertJudgeCExecutions(t, s, 1)
	if got := s.ex.Attempts("j3"); got != 1 {
		t.Fatalf("blindly resent after lost response: attempts=%d", got)
	}
}

func TestJudgeC_J4RepeatedUncertainFailures(t *testing.T) {
	s := newJudgeC(t, 7, func(_ exchange.Request, attempt int) exchange.Fault {
		if attempt <= 5 {
			return exchange.Fault{Kind: exchange.KindDropRequest}
		}
		if attempt == 6 {
			return exchange.Fault{Kind: exchange.KindLoseResponse}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	if _, err := s.eng.Submit(context.Background(), judgeCIntent("j4", exchange.Buy)); err != nil {
		t.Fatal(err)
	}
	assertJudgeCExecutions(t, s, 1)
}

func TestJudgeC_J5RetryReconcileRace(t *testing.T) {
	var allow atomic.Bool
	s := newJudgeC(t, 2, func(_ exchange.Request, _ int) exchange.Fault {
		if !allow.Load() {
			return exchange.Fault{Kind: exchange.KindDropRequest}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	in := judgeCIntent("j5", exchange.Buy)
	if _, err := s.eng.Submit(context.Background(), in); !errors.Is(err, engine.ErrUnresolved) {
		t.Fatalf("initial err=%v", err)
	}
	allow.Store(true)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); <-start; _, _ = s.eng.Recover(context.Background(), in.ClOrdID) }()
	go func() { defer wg.Done(); <-start; _ = s.rec.RunOnce(context.Background()) }()
	close(start)
	wg.Wait()
	if _, err := s.eng.Recover(context.Background(), in.ClOrdID); err != nil {
		t.Fatal(err)
	}
	assertJudgeCExecutions(t, s, 1)
}

func TestJudgeC_J6RecoveryStorm(t *testing.T) {
	const n = 96
	var allow atomic.Bool
	s := newJudgeC(t, 1, func(_ exchange.Request, _ int) exchange.Fault {
		if !allow.Load() {
			return exchange.Fault{Kind: exchange.KindDropRequest}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	in := judgeCIntent("j6", exchange.Buy)
	if _, err := s.eng.Submit(context.Background(), in); !errors.Is(err, engine.ErrUnresolved) {
		t.Fatalf("initial err=%v", err)
	}
	allow.Store(true)
	start := make(chan struct{})
	errCh := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := s.eng.Recover(context.Background(), in.ClOrdID)
			errCh <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	assertJudgeCExecutions(t, s, 1)
}

func TestJudgeC_J7LegitimateIdenticalTrades(t *testing.T) {
	s := newJudgeC(t, 2, nil)
	for _, id := range []string{"j7-a", "j7-b"} {
		if _, err := s.eng.Submit(context.Background(), judgeCIntent(id, exchange.Buy)); err != nil {
			t.Fatal(err)
		}
	}
	assertJudgeCExecutions(t, s, 2)
}

func TestJudgeC_J8BuyThenSell(t *testing.T) {
	s := newJudgeC(t, 2, nil)
	if _, err := s.eng.Submit(context.Background(), judgeCIntent("j8-buy", exchange.Buy)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.eng.Submit(context.Background(), judgeCIntent("j8-sell", exchange.Sell)); err != nil {
		t.Fatal(err)
	}
	assertJudgeCExecutions(t, s, 2)
}

func TestJudgeC_J9ManyIndependentOrders(t *testing.T) {
	const n = 128
	s := newJudgeC(t, 3, func(req exchange.Request, attempt int) exchange.Fault {
		if attempt == 1 {
			last := req.ClOrdID[len(req.ClOrdID)-1]
			if last%3 == 0 {
				return exchange.Fault{Kind: exchange.KindDropRequest}
			}
			if last%3 == 1 {
				return exchange.Fault{Kind: exchange.KindLoseResponse}
			}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	errCh := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("j9-%03d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.eng.Submit(context.Background(), judgeCIntent(id, exchange.Buy))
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
	assertJudgeCExecutions(t, s, n)
}

func TestJudgeC_J10SameIntentReplay(t *testing.T) {
	const n = 64
	s := newJudgeC(t, 2, nil)
	in := judgeCIntent("j10", exchange.Buy)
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
	assertJudgeCExecutions(t, s, 1)
}

func TestJudgeC_J12HighContentionStress(t *testing.T) {
	const rounds = 250
	s := newJudgeC(t, 1, nil)
	for r := 0; r < rounds; r++ {
		id := fmt.Sprintf("j12-%03d", r)
		_, _, err := s.st.Create(store.Order{ClOrdID: id, Strategy: "judge", Symbol: "BTCUSDT", Side: exchange.Buy, Qty: 0.125})
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); _, _ = s.eng.Recover(context.Background(), id) }()
		}
		wg.Wait()
	}
	assertJudgeCExecutions(t, s, rounds)
}

func TestJudgeC_J13RetryBoundednessAndJ15ErrorIntegrity(t *testing.T) {
	s := newJudgeC(t, 3, func(exchange.Request, int) exchange.Fault {
		return exchange.Fault{Kind: exchange.KindDropRequest}
	})
	in := judgeCIntent("never", exchange.Buy)
	started := time.Now()
	_, err := s.eng.Submit(context.Background(), in)
	if !errors.Is(err, engine.ErrUnresolved) {
		t.Fatalf("err=%v", err)
	}
	if time.Since(started) > time.Second {
		t.Fatalf("recovery took %v", time.Since(started))
	}
	if got := s.ex.Attempts(in.ClOrdID); got != 3 {
		t.Fatalf("attempts=%d, want 3", got)
	}
	rec, getErr := s.st.Get(in.ClOrdID)
	if getErr != nil || rec.State != store.StateUnknown || rec.ExecutionID != "" {
		t.Fatalf("record=%+v err=%v", rec, getErr)
	}
	assertJudgeCExecutions(t, s, 0)
}

func TestJudgeC_J14GoroutineStability(t *testing.T) {
	s := newJudgeC(t, 1, func(exchange.Request, int) exchange.Fault {
		return exchange.Fault{Kind: exchange.KindDropRequest}
	})
	runtime.GC()
	base := runtime.NumGoroutine()
	for i := 0; i < 100; i++ {
		stop := s.rec.Start(time.Millisecond)
		stop()
	}
	for i := 0; i < 200; i++ {
		_, _ = s.eng.Submit(context.Background(), judgeCIntent(fmt.Sprintf("leak-%03d", i), exchange.Buy))
	}
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	if delta := runtime.NumGoroutine() - base; delta > 8 {
		t.Fatalf("goroutine growth=%d", delta)
	}
}

// Candidate-specific: NaN and infinities are not valid economic quantities.
// A comparison of only Qty <= 0 accepts them and creates a real execution.
func TestJudgeC_NonFiniteQuantityRejected(t *testing.T) {
	for _, tc := range []struct {
		name string
		qty  float64
	}{
		{name: "NaN", qty: math.NaN()},
		{name: "PositiveInfinity", qty: math.Inf(1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newJudgeC(t, 1, nil)
			in := judgeCIntent("bad-"+tc.name, exchange.Buy)
			in.Qty = tc.qty
			_, err := s.eng.Submit(context.Background(), in)
			got := len(s.ex.Executions())
			if !errors.Is(err, engine.ErrInvalidIntent) || got != 0 {
				t.Fatalf("invalid quantity %v returned err=%v and economic executions=%d", tc.qty, err, got)
			}
		})
	}
}

// Candidate-specific: each Engine has only a 16-bit random prefix and starts
// its sequence at one. With 65,537 engine instances, two distinct first trades
// must share an auto-generated logical ID (pigeonhole principle).
func TestJudgeC_AutoIdentityCollisionAcrossEngines(t *testing.T) {
	ex := exchange.New(nil)
	st := store.New()
	seen := make(map[string]int, 1<<16)
	const submissions = (1 << 16) + 1
	for i := 0; i < submissions; i++ {
		eng := engine.New(ex, st, engine.Options{MaxAttempts: 1, MaxQueries: 1, QueryPoll: time.Nanosecond, RetryBackoff: time.Nanosecond})
		rc, err := eng.Submit(context.Background(), judgeCIntent("", exchange.Buy))
		if err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
		if prior, dup := seen[rc.ClOrdID]; dup {
			if got := len(ex.Executions()); got != i {
				t.Fatalf("unexpected ledger size at collision: got=%d want=%d", got, i)
			}
			t.Fatalf("distinct trades %d and %d shared generated ID %q and collapsed to one execution", prior, i, rc.ClOrdID)
		}
		seen[rc.ClOrdID] = i
		if !strings.HasSuffix(rc.ClOrdID, "-000001") {
			t.Fatalf("unexpected first generated ID %q", rc.ClOrdID)
		}
	}
	t.Fatal("65,537 first IDs unexpectedly fit into a 65,536-value prefix space")
}
