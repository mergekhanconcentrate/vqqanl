// 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
package exchange_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"traderace/exchange"
)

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

func TestExchangeExecutesOncePerKeyConcurrentSubmits(t *testing.T) {
	ex := exchange.New(nil)
	req := exchange.Request{ClOrdID: "dedup-1", Side: exchange.Buy, Symbol: "BTCUSDT", Qty: 0.1}

	const n = 64
	receipts := make([]exchange.Receipt, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rc, err := ex.Submit(context.Background(), req)
			if err != nil {
				t.Errorf("submit %d: %v", i, err)
				return
			}
			receipts[i] = rc
		}(i)
	}
	wg.Wait()

	for i, rc := range receipts {
		if rc.ExecID != "EXEC-dedup-1" {
			t.Fatalf("submit %d got exec %q, want %q", i, rc.ExecID, "EXEC-dedup-1")
		}
	}
	if got := len(ex.Executions()); got != 1 {
		t.Fatalf("economic executions = %d, want 1", got)
	}
	if got := ex.Attempts("dedup-1"); got != 1 {
		t.Fatalf("attempts = %d, want 1 (concurrent duplicates join the in-flight request)", got)
	}
}

func TestExchangeDuplicateAfterLostResponseReturnsOriginalReceipt(t *testing.T) {
	ex := exchange.New(func(_ exchange.Request, attempt int) exchange.Fault {
		if attempt == 1 {
			return exchange.Fault{Kind: exchange.KindLoseResponse}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	ctx := context.Background()
	req := exchange.Request{ClOrdID: "dup-1", Side: exchange.Buy, Symbol: "BTCUSDT", Qty: 0.1}

	if _, err := ex.Submit(ctx, req); !errors.Is(err, exchange.ErrResponseLost) {
		t.Fatalf("first submit err = %v, want ErrResponseLost", err)
	}
	status, qrc, _ := ex.Query(ctx, "dup-1")
	if status != exchange.StatusExecuted {
		t.Fatalf("query status = %v, want EXECUTED", status)
	}
	rc, err := ex.Submit(ctx, req)
	if err != nil {
		t.Fatalf("resubmit: %v", err)
	}
	if rc.ExecID != qrc.ExecID {
		t.Fatalf("resubmit exec %q, want original %q", rc.ExecID, qrc.ExecID)
	}
	if got := len(ex.Executions()); got != 1 {
		t.Fatalf("economic executions = %d, want 1", got)
	}
}

func TestExchangeQueryLifecycle(t *testing.T) {
	gate := make(chan struct{})
	ex := exchange.New(func(_ exchange.Request, _ int) exchange.Fault {
		return exchange.Fault{Kind: exchange.KindBlock, Unblock: gate}
	})
	ctx := context.Background()
	req := exchange.Request{ClOrdID: "life-1", Side: exchange.Buy, Symbol: "BTCUSDT", Qty: 0.1}

	if st, _, _ := ex.Query(ctx, "life-1"); st != exchange.StatusNotFound {
		t.Fatalf("fresh query status = %v, want NOT_FOUND", st)
	}

	type result struct {
		rc  exchange.Receipt
		err error
	}
	res := make(chan result, 1)
	go func() {
		rc, err := ex.Submit(ctx, req)
		res <- result{rc, err}
	}()
	waitFor(t, "request to be parked in flight", func() bool { return ex.Pending("life-1") })
	if st, _, _ := ex.Query(ctx, "life-1"); st != exchange.StatusProcessing {
		t.Fatalf("in-flight query status = %v, want PROCESSING", st)
	}

	close(gate)
	r := <-res
	if r.err != nil || r.rc.ExecID != "EXEC-life-1" {
		t.Fatalf("gated submit result = %+v, %v", r.rc, r.err)
	}
	if st, rc, _ := ex.Query(ctx, "life-1"); st != exchange.StatusExecuted || rc.ExecID != "EXEC-life-1" {
		t.Fatalf("final query = %v %+v", st, rc)
	}
	if got := len(ex.Executions()); got != 1 {
		t.Fatalf("economic executions = %d, want 1", got)
	}
}

func TestExchangeBlockedRequestCanceledIsNotExecuted(t *testing.T) {
	gate := make(chan struct{})
	ex := exchange.New(func(_ exchange.Request, attempt int) exchange.Fault {
		if attempt == 1 {
			return exchange.Fault{Kind: exchange.KindBlock, Unblock: gate}
		}
		return exchange.Fault{Kind: exchange.KindNone}
	})
	req := exchange.Request{ClOrdID: "cancel-1", Side: exchange.Buy, Symbol: "BTCUSDT", Qty: 0.1}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := ex.Submit(ctx, req); !errors.Is(err, exchange.ErrRequestDropped) {
		t.Fatalf("canceled submit err = %v, want ErrRequestDropped", err)
	}
	if st, _, _ := ex.Query(context.Background(), "cancel-1"); st != exchange.StatusNotFound {
		t.Fatalf("status after cancellation = %v, want NOT_FOUND (must not execute)", st)
	}
	if got := len(ex.Executions()); got != 0 {
		t.Fatalf("economic executions = %d, want 0", got)
	}

	// The abandoned key never executed, so a later attempt is a fresh,
	// legitimate submission that executes exactly once.
	rc, err := ex.Submit(context.Background(), req)
	if err != nil || rc.ExecID != "EXEC-cancel-1" {
		t.Fatalf("later submit = %+v, %v", rc, err)
	}
	if got := len(ex.Executions()); got != 1 {
		t.Fatalf("economic executions = %d, want 1", got)
	}
}
