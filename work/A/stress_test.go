// 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
package main_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"traderace/internal/engine"
	"traderace/internal/exchange"
	"traderace/internal/model"
)

// TestStressMixedFailureTraffic drives a large mixed workload through the
// engine while a reconciliation loop races it continuously. Every order
// must settle to exactly one economic execution despite lost requests,
// lost responses, stalled responses and concurrent recovery.
func TestStressMixedFailureTraffic(t *testing.T) {
	const orders = 96
	key := func(i int) string { return fmt.Sprintf("C-%04d", i) }

	script := exchange.FaultScript{
		FailBeforeExec:     map[string]int{},
		DropAfterExec:      map[string]int{},
		StallFirstResponse: map[string]time.Duration{},
	}
	for i := 1; i <= orders; i++ {
		switch i % 4 {
		case 0:
			script.FailBeforeExec[key(i)] = 1 + i%2
		case 1:
			script.DropAfterExec[key(i)] = 1 + i%3
		case 2:
			script.StallFirstResponse[key(i)] = testStall
		}
	}

	s := newStack(t, engine.Config{MaxAttempts: 8}, script)
	ctx := context.Background()

	intents := make(map[string]model.OrderIntent, orders)
	for i := 1; i <= orders; i++ {
		side := model.Buy
		if i%2 == 1 {
			side = model.Sell
		}
		sym := "BTCUSDT"
		if i%3 == 0 {
			sym = "ETHUSDT"
		}
		intents[key(i)] = model.OrderIntent{Symbol: sym, Side: side, Quantity: "0.25"}
	}

	stop := make(chan struct{})
	var swg sync.WaitGroup
	swg.Add(1)
	go func() { // reconciliation racing the entire workload
		defer swg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = s.rec.Pass(ctx) // transient probe failures are retried on the next pass; final assertions judge outcomes
			time.Sleep(time.Millisecond)
		}
	}()

	const workers = 12
	jobs := make(chan int)
	var wwg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wwg.Add(1)
		go func() {
			defer wwg.Done()
			for i := range jobs {
				id := key(i)
				res, err := s.eng.SubmitKeyed(ctx, id, intents[id])
				if err != nil || res.State != model.StateConfirmed {
					t.Errorf("order %s: state=%s err=%v", id, res.State, err)
				}
			}
		}()
	}
	for i := 1; i <= orders; i++ {
		jobs <- i
	}
	close(jobs)
	wwg.Wait()
	close(stop)
	swg.Wait()

	// Invariant checks across the whole workload.
	if got := s.sim.ExecCount(); got != orders {
		t.Fatalf("venue executions=%d, want %d", got, orders)
	}
	seen := make(map[string]bool)
	for _, e := range s.sim.Executions() {
		if seen[e.ClientOrderID] {
			t.Fatalf("duplicate economic executions for %s", e.ClientOrderID)
		}
		seen[e.ClientOrderID] = true
		want, ok := intents[e.ClientOrderID]
		if !ok {
			t.Fatalf("execution for unknown order %s", e.ClientOrderID)
		}
		if e.Symbol != want.Symbol || e.Side != want.Side || e.Quantity != want.Quantity {
			t.Fatalf("execution %+v does not echo intent %+v", e, want)
		}
	}
	for i := 1; i <= orders; i++ {
		rec := s.recordState(t, key(i))
		if rec.State != model.StateConfirmed || rec.Fill == nil {
			t.Fatalf("order %s unsettled: state=%s fill=%v", key(i), rec.State, rec.Fill)
		}
		if rec.Attempts < 1 || rec.Attempts > 32 {
			t.Fatalf("order %s attempts out of bounds: %d", key(i), rec.Attempts)
		}
	}
}
