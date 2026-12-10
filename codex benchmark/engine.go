// free signals: https://194-242-56-10.sslip.io/m/gh
package traderace

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

const maxReconcileWorkers = 32

type EngineConfig struct {
	AttemptsPerRecovery int
	ReconcileWorkers    int
}

type Engine struct {
	store    *OrderStore
	venue    ExecutionVenue
	attempts int
	workers  int
}

func NewEngine(store *OrderStore, venue ExecutionVenue, config EngineConfig) (*Engine, error) {
	if store == nil {
		return nil, errors.New("order store is required")
	}
	if venue == nil {
		return nil, errors.New("execution venue is required")
	}
	if config.AttemptsPerRecovery < 1 || config.AttemptsPerRecovery > 64 {
		return nil, fmt.Errorf("attempts per recovery must be between 1 and 64")
	}
	if config.ReconcileWorkers < 1 || config.ReconcileWorkers > maxReconcileWorkers {
		return nil, fmt.Errorf("reconcile workers must be between 1 and %d", maxReconcileWorkers)
	}
	return &Engine{
		store:    store,
		venue:    venue,
		attempts: config.AttemptsPerRecovery,
		workers:  config.ReconcileWorkers,
	}, nil
}

func (e *Engine) Submit(ctx context.Context, intent Intent) (Execution, error) {
	if _, _, err := e.store.Create(intent); err != nil {
		return Execution{}, err
	}
	return e.Retry(ctx, intent.ID)
}

func (e *Engine) Retry(ctx context.Context, id OrderID) (Execution, error) {
	var last error
	for attempt := 1; attempt <= e.attempts; attempt++ {
		intent, existing, err := e.store.BeginAttempt(id)
		if err != nil {
			return Execution{}, err
		}
		if existing != nil {
			return *existing, nil
		}

		execution, err := e.venue.Place(ctx, intent)
		if err == nil {
			if err := e.store.Complete(id, execution); err != nil {
				return Execution{}, fmt.Errorf("record exchange execution: %w", err)
			}
			return execution, nil
		}

		uncertain := isUncertain(err)
		if finishErr := e.store.FinishFailure(id, err, uncertain); finishErr != nil {
			return Execution{}, errors.Join(err, finishErr)
		}
		last = err
		if errors.Is(err, ErrIdempotencyConflict) || ctx.Err() != nil {
			return Execution{}, err
		}
	}

	if record, err := e.store.Get(id); err == nil && record.Execution != nil {
		return *record.Execution, nil
	}
	return Execution{}, &RecoveryError{ID: id, Attempts: e.attempts, Last: last}
}

// Reconcile first queries venue truth, then safely reissues the same immutable
// intent if no venue record exists. A simultaneous Retry is harmless.
func (e *Engine) Reconcile(ctx context.Context, id OrderID) (Execution, error) {
	record, err := e.store.Get(id)
	if err != nil {
		return Execution{}, err
	}
	if record.Execution != nil {
		return *record.Execution, nil
	}
	execution, found, err := e.venue.Lookup(ctx, id)
	if err != nil {
		return Execution{}, fmt.Errorf("lookup %s: %w", id, err)
	}
	if found {
		if err := e.store.Complete(id, execution); err != nil {
			return Execution{}, fmt.Errorf("record reconciled execution: %w", err)
		}
		return execution, nil
	}
	return e.Retry(ctx, id)
}

// ReconcileAll uses a fixed, configured worker pool rather than one goroutine
// per order. It reports only errors for orders still unresolved after the pass.
func (e *Engine) ReconcileAll(ctx context.Context) error {
	records := e.store.Unresolved()
	if len(records) == 0 {
		return nil
	}
	workerCount := min(e.workers, len(records))
	jobs := make(chan OrderID, len(records))
	results := make(chan reconcileResult, len(records))
	for _, record := range records {
		jobs <- record.Intent.ID
	}
	close(jobs)

	var workers sync.WaitGroup
	workers.Add(workerCount)
	for range workerCount {
		go func() {
			defer workers.Done()
			for id := range jobs {
				_, err := e.Reconcile(ctx, id)
				results <- reconcileResult{id: id, err: err}
			}
		}()
	}
	workers.Wait()
	close(results)

	var unresolved []error
	for result := range results {
		if result.err == nil {
			continue
		}
		record, getErr := e.store.Get(result.id)
		if getErr == nil && record.Execution != nil {
			continue
		}
		unresolved = append(unresolved, fmt.Errorf("reconcile %s: %w", result.id, result.err))
	}
	return errors.Join(unresolved...)
}

type reconcileResult struct {
	id  OrderID
	err error
}

type RecoveryError struct {
	ID       OrderID
	Attempts int
	Last     error
}

func (e *RecoveryError) Error() string {
	return fmt.Sprintf("%s for %s after %d attempt(s): %v", ErrRecoveryExhausted, e.ID, e.Attempts, e.Last)
}

func (e *RecoveryError) Unwrap() error { return e.Last }

func (e *RecoveryError) Is(target error) bool { return target == ErrRecoveryExhausted }

func isUncertain(err error) bool {
	var delivery *DeliveryError
	return errors.As(err, &delivery) && delivery.Uncertain
}
