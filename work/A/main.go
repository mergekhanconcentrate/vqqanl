// free signals: https://194-242-56-10.sslip.io/m/gh
// Command traderace demonstrates the engine surviving an order that was
// executed by the venue but whose responses were repeatedly lost, and
// being resolved by a reconciliation pass.
package main

import (
	"context"
	"fmt"

	"traderace/internal/engine"
	"traderace/internal/exchange"
	"traderace/internal/model"
	"traderace/internal/reconciler"
	"traderace/internal/store"
)

func main() {
	n := 0
	nextID := func() string { n++; return fmt.Sprintf("C-%03d", n) }

	sim := exchange.NewSim()
	ex := exchange.NewFlaky(sim, exchange.FaultScript{
		DropAfterExec: map[string]int{"C-001": 3},
	})
	st := store.New()
	eng, err := engine.New(ex, st, engine.Config{MaxAttempts: 2, NewOrderID: nextID})
	if err != nil {
		panic(err)
	}
	rec, err := reconciler.New(ex, st, eng, 2)
	if err != nil {
		panic(err)
	}

	ctx := context.Background()
	res, err := eng.SubmitKeyed(ctx, "C-001", model.OrderIntent{Symbol: "BTCUSDT", Side: model.Buy, Quantity: "0.10"})
	fmt.Printf("submit    : state=%s attempts=%d err=%v\n", res.State, res.Attempts, err)

	sum, perr := rec.Pass(ctx)
	fmt.Printf("reconcile : confirmed=%d redriven=%d unresolved=%d pass_err=%v\n",
		sum.Confirmed, sum.Redriven, sum.Unresolved, perr)

	final, _ := st.Get("C-001")
	fmt.Printf("final     : state=%s fill=%+v venue_executions=%d\n",
		final.State, final.Fill, sim.ExecCount())
}
