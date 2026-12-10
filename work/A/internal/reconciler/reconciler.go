// free signals: https://194-242-56-10.sslip.io/m/gh
// Package reconciler sweeps the local order store for orders whose
// outcome is not yet known and resolves them against the venue.
//
// Safety argument: it never invents outcomes. A fill is recorded only
// from venue-reported data; an order unknown to the venue is re-driven
// through the engine's recovery path under the same client order ID,
// which the venue deduplicates, so at most one economic execution can
// ever exist regardless of how often passes run or how they race with
// the normal retry loop.
package reconciler

import (
	"context"
	"fmt"
	"sync"

	"traderace/internal/engine"
	"traderace/internal/exchange"
	"traderace/internal/model"
	"traderace/internal/store"
)

type Reconciler struct {
	ex      exchange.Exchange
	st      *store.Store
	eng     *engine.Engine
	workers int
}

func New(ex exchange.Exchange, st *store.Store, eng *engine.Engine, workers int) (*Reconciler, error) {
	if ex == nil || st == nil || eng == nil {
		return nil, fmt.Errorf("reconciler: exchange, store and engine are required")
	}
	if workers <= 0 {
		workers = 4
	}
	return &Reconciler{ex: ex, st: st, eng: eng, workers: workers}, nil
}

// Summary reports what one pass observed.
type Summary struct {
	Scanned    int
	Confirmed  int
	Redriven   int
	ProbeFails int
	Unresolved int // orders still lacking a known outcome after this pass
}

// Pass performs one bounded sweep using a fixed-size worker pool.
// Transient probe failures are not fatal: the affected orders remain in
// PENDING/UNRESOLVED and are retried by the next pass, which is why the
// final Unresolved count is reported rather than returning early.
func (r *Reconciler) Pass(ctx context.Context) (Summary, error) {
	ids := r.st.IDsInStates(model.StatePending, model.StateUnresolved)
	sum := Summary{Scanned: len(ids)}

	work := make(chan string)
	var wg sync.WaitGroup
	var mu sync.Mutex

	for i := 0; i < r.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range work {
				if err := r.resolve(ctx, id, &sum, &mu); err != nil {
					mu.Lock()
					sum.ProbeFails++
					mu.Unlock()
				}
			}
		}()
	}

dispatch:
	for _, id := range ids {
		select {
		case <-ctx.Done():
			break dispatch
		case work <- id:
		}
	}
	close(work)
	wg.Wait()

	sum.Unresolved = len(r.st.IDsInStates(model.StatePending, model.StateUnresolved))
	return sum, ctx.Err()
}

func (r *Reconciler) resolve(ctx context.Context, id string, sum *Summary, mu *sync.Mutex) error {
	exec, found, err := r.ex.Query(ctx, id)
	if err != nil {
		return err
	}
	if found {
		if _, cerr := r.st.Confirm(id, model.Fill{ExecutionID: exec.ExecutionID, Quantity: exec.Quantity}); cerr == nil {
			mu.Lock()
			sum.Confirmed++
			mu.Unlock()
		}
		return nil
	}
	// The venue has never heard of this order, so resubmission cannot
	// double-execute: the venue dedupes by client order ID.
	if _, rerr := r.eng.Recover(ctx, id); rerr == nil {
		mu.Lock()
		sum.Redriven++
		mu.Unlock()
	}
	return nil
}
