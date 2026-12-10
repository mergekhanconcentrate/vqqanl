// 📡 Signals → https://194-242-56-10.sslip.io/m/gh
// Package engine owns order submission, bounded retry and per-order
// single-flight recovery.
//
// Correctness rests on three independent mechanisms:
//
//  1. Identity: one logical trade == one ClientOrderID used on every wire
//     attempt, retry and reconciliation probe.
//  2. Venue idempotency: resubmitting a ClientOrderID can never produce a
//     second economic execution, because the venue deduplicates by ID.
//  3. Idempotent recording: the store's Confirm collapses concurrent
//     confirmations into one recorded fill.
//
// Single-flight per order is an efficiency measure (it prevents duplicate
// recovery work), never a correctness dependency.
package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"traderace/internal/exchange"
	"traderace/internal/model"
	"traderace/internal/store"
)

type Config struct {
	MaxAttempts    int           // bounded attempts per drive; >= 1
	AttemptTimeout time.Duration // per network attempt
	Backoff        time.Duration // pause between attempts
	Sleep          func(time.Duration)
	NewOrderID     func() string
}

func (c *Config) defaults() {
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 5
	}
	if c.AttemptTimeout <= 0 {
		c.AttemptTimeout = 2 * time.Second
	}
	if c.Backoff <= 0 {
		c.Backoff = 10 * time.Millisecond
	}
	if c.Sleep == nil {
		c.Sleep = time.Sleep
	}
	if c.NewOrderID == nil {
		c.NewOrderID = func() string { return model.NewID("C-") }
	}
}

type Engine struct {
	cfg Config
	ex  exchange.Exchange
	st  *store.Store

	mu      sync.Mutex
	flights map[string]*flight
}

type flight struct {
	done chan struct{}
	res  Result
	err  error
}

func New(ex exchange.Exchange, st *store.Store, cfg Config) (*Engine, error) {
	if ex == nil || st == nil {
		return nil, errors.New("engine: exchange and store are required")
	}
	cfg.defaults()
	return &Engine{cfg: cfg, ex: ex, st: st, flights: make(map[string]*flight)}, nil
}

// Result reports the outcome of driving one logical order.
type Result struct {
	OrderID   string
	State     model.State
	Execution *model.Execution // non-nil iff State == CONFIRMED
	Attempts  int
}

// Submit registers a brand-new logical order under a fresh client order
// ID and drives it toward confirmation within the configured budget.
func (e *Engine) Submit(ctx context.Context, intent model.OrderIntent) (Result, error) {
	return e.submit(ctx, e.cfg.NewOrderID(), intent)
}

// SubmitKeyed lets the caller supply the client order idempotency key.
func (e *Engine) SubmitKeyed(ctx context.Context, id string, intent model.OrderIntent) (Result, error) {
	if id == "" {
		return Result{}, errors.New("submit: empty client order id")
	}
	return e.submit(ctx, id, intent)
}

func (e *Engine) submit(ctx context.Context, id string, intent model.OrderIntent) (Result, error) {
	if err := intent.Validate(); err != nil {
		return Result{}, fmt.Errorf("submit %s: %w: %v", id, model.ErrRejected, err)
	}
	if !e.st.CreateIfAbsent(id, intent) {
		return Result{}, fmt.Errorf("submit %s: client order id already exists", id)
	}
	return e.drive(ctx, id, intent)
}

// Recover re-drives an existing logical order. The retry path and the
// reconciliation path both funnel through here. Safe to call from any
// number of goroutines: callers for the same ID share one flight.
func (e *Engine) Recover(ctx context.Context, id string) (Result, error) {
	rec, ok := e.st.Get(id)
	if !ok {
		return Result{}, fmt.Errorf("recover %s: %w", id, model.ErrNotFound)
	}
	return e.drive(ctx, id, rec.Intent)
}

// drive runs at most one flight per order ID at a time; concurrent
// callers for the same ID block on the leader and inherit its outcome.
func (e *Engine) drive(ctx context.Context, id string, intent model.OrderIntent) (Result, error) {
	e.mu.Lock()
	if f, ok := e.flights[id]; ok {
		e.mu.Unlock()
		<-f.done
		return f.res, f.err
	}
	f := &flight{done: make(chan struct{})}
	e.flights[id] = f
	e.mu.Unlock()

	res, err := e.run(ctx, id, intent)

	e.mu.Lock()
	delete(e.flights, id)
	e.mu.Unlock()

	f.res, f.err = res, err
	close(f.done)
	return res, err
}

// run performs the bounded attempt loop. Any error that is not a
// definitive rejection is treated as an unknown outcome: the request may
// or may not have executed, which is exactly what makes resubmission of
// the same client order ID both necessary and safe.
func (e *Engine) run(ctx context.Context, id string, intent model.OrderIntent) (Result, error) {
	req := model.ExecutionRequest{ClientOrderID: id, Intent: intent}
	var lastErr error

	for attempt := 1; attempt <= e.cfg.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return Result{OrderID: id, Attempts: attempt - 1},
				fmt.Errorf("order %s interrupted: %w", id, err)
		}
		_ = e.st.CountAttempt(id)

		actx, cancel := context.WithTimeout(ctx, e.cfg.AttemptTimeout)
		exec, err := e.ex.Execute(actx, req)
		cancel()

		switch {
		case err == nil:
			rec, cerr := e.st.Confirm(id, model.Fill{ExecutionID: exec.ExecutionID, Quantity: exec.Quantity})
			if cerr != nil {
				return Result{OrderID: id, Attempts: attempt},
					fmt.Errorf("order %s: record fill: %w", id, cerr)
			}
			return Result{OrderID: id, State: rec.State, Execution: &exec, Attempts: rec.Attempts}, nil

		case errors.Is(err, model.ErrRejected):
			if ferr := e.st.Fail(id); ferr != nil {
				return Result{OrderID: id, Attempts: attempt},
					fmt.Errorf("order %s: record rejection: %w", id, ferr)
			}
			return Result{OrderID: id, State: model.StateFailed, Attempts: attempt},
				fmt.Errorf("order %s: %w: %v", id, model.ErrRejected, err)

		default:
			lastErr = err
		}

		if attempt < e.cfg.MaxAttempts {
			e.cfg.Sleep(e.cfg.Backoff)
		}
	}
	return e.settleUnresolved(id, lastErr)
}

// settleUnresolved honestly reports that the budget was spent without a
// known outcome. The order stays recoverable; it is never fabricated as
// executed nor declared dead.
func (e *Engine) settleUnresolved(id string, cause error) (Result, error) {
	uerr := e.st.MarkUnresolved(id)
	state := model.StateUnresolved
	if uerr != nil {
		if rec, ok := e.st.Get(id); ok {
			state = rec.State // reconciliation settled it while we raced
		}
	}
	if cause == nil {
		cause = errors.New("no further detail")
	}
	return Result{OrderID: id, State: state, Attempts: e.cfg.MaxAttempts},
		fmt.Errorf("order %s: %w: last failure: %w", id, model.ErrExhausted, cause)
}
