// free signals: https://194-242-56-10.sslip.io/m/gh
// Package recon reconciles orders left in non-terminal states.
//
// Reconciliation runs concurrently with the engine's own retry path and uses
// exactly the same recovery entry point, so both paths contend for the same
// per-order lease instead of racing each other.
package recon

import (
	"context"
	"sync"
	"time"

	"traderace/engine"
	"traderace/exchange"
	"traderace/store"
)

// Recovery is the outcome of one reconciliation pass for one order.
type Recovery struct {
	ClOrdID string
	Receipt exchange.Receipt
	Err     error
}

// Reconciler drives unresolved orders through the engine's recovery path.
type Reconciler struct {
	st  *store.Store
	eng *engine.Engine

	mu      sync.Mutex
	lastErr error
}

// New creates a Reconciler.
func New(st *store.Store, eng *engine.Engine) *Reconciler {
	return &Reconciler{st: st, eng: eng}
}

// RunOnce recovers every non-terminal order once, sequentially, through the
// shared bounded recovery path.
func (r *Reconciler) RunOnce(ctx context.Context) []Recovery {
	ids := r.st.NonTerminal()
	out := make([]Recovery, 0, len(ids))
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		rc, err := r.eng.Recover(ctx, id)
		if err != nil {
			r.note(err)
		}
		out = append(out, Recovery{ClOrdID: id, Receipt: rc, Err: err})
	}
	return out
}

func (r *Reconciler) note(err error) {
	r.mu.Lock()
	r.lastErr = err
	r.mu.Unlock()
}

// LastError returns the most recent recovery error observed.
func (r *Reconciler) LastError() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastErr
}

// Start launches a single background reconciliation goroutine; the returned
// function stops it and waits for it to exit, so no goroutines are leaked.
func (r *Reconciler) Start(interval time.Duration) func() {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				r.RunOnce(ctx)
			}
		}
	}()
	return func() {
		cancel()
		wg.Wait()
	}
}
