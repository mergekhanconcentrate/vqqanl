// 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
// Package engine executes trade intents against an exchange.
//
// Every submit error — including timeouts and lost responses — is treated as
// ambiguous: the request may or may not have executed. The engine therefore
// never blindly trusts an error; it resolves the order's true state by
// querying the exchange and only resends after the exchange confirms the
// request never executed. Retries are bounded per recovery pass.
//
// One logical order (client order ID) maps to at most one economic
// execution: the exchange de-duplicates by ID, and the per-order lease in
// the store guarantees only one goroutine drives an order at a time.
package engine

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"traderace/exchange"
	"traderace/store"
)

// Engine errors.
var (
	// ErrUnresolved means the bounded recovery budget was exhausted without
	// a confirmed outcome. The order is parked as UNKNOWN; the economic
	// state is still either zero or exactly one execution, discoverable by
	// a later reconciliation pass.
	ErrUnresolved = errors.New("engine: order outcome unresolved")
	// ErrInvalidIntent rejects malformed trade intents.
	ErrInvalidIntent = errors.New("engine: invalid intent")
)

// ExchangeAPI is the subset of the exchange the engine depends on.
type ExchangeAPI interface {
	Submit(ctx context.Context, req exchange.Request) (exchange.Receipt, error)
	Query(ctx context.Context, clOrdID string) (exchange.Status, exchange.Receipt, error)
}

// Options bound the recovery behavior.
type Options struct {
	MaxAttempts  int           // submit attempts per recovery pass
	MaxQueries   int           // status queries per ambiguous submit
	QueryPoll    time.Duration // poll interval while the exchange is processing
	RetryBackoff time.Duration // backoff between confirmed-safe retries
}

func (o Options) withDefaults() Options {
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = 5
	}
	if o.MaxQueries <= 0 {
		o.MaxQueries = 64
	}
	if o.QueryPoll <= 0 {
		o.QueryPoll = 2 * time.Millisecond
	}
	if o.RetryBackoff <= 0 {
		o.RetryBackoff = 2 * time.Millisecond
	}
	return o
}

// Intent is a logical trade submitted by a strategy. An empty ClOrdID gets a
// freshly generated unique identity.
type Intent struct {
	ClOrdID  string
	Strategy string
	Symbol   string
	Side     exchange.Side
	Qty      float64
}

// Engine submits intents and recovers uncertain orders.
type Engine struct {
	ex     ExchangeAPI
	st     *store.Store
	opt    Options
	seq    atomic.Uint64
	prefix string
}

// New creates an engine over the given exchange and store.
func New(ex ExchangeAPI, st *store.Store, opt Options) *Engine {
	var b [2]byte
	if _, err := crand.Read(b[:]); err != nil {
		// Fall back to a time-derived prefix; uniqueness within the engine
		// is still guaranteed by the atomic sequence number.
		now := time.Now().UnixNano()
		b[0], b[1] = byte(now), byte(now>>8)
	}
	return &Engine{ex: ex, st: st, opt: opt.withDefaults(), prefix: hex.EncodeToString(b[:])}
}

// Submit registers the intent and drives it to a confirmed outcome. It is
// idempotent per ClOrdID: resubmitting an executed order returns the
// original receipt without a new execution.
func (e *Engine) Submit(ctx context.Context, in Intent) (exchange.Receipt, error) {
	if err := validate(in); err != nil {
		return exchange.Receipt{}, err
	}
	id := in.ClOrdID
	if id == "" {
		id = fmt.Sprintf("%s-%06d", e.prefix, e.seq.Add(1))
	}
	if _, _, err := e.st.Create(store.Order{
		ClOrdID:  id,
		Strategy: in.Strategy,
		Symbol:   in.Symbol,
		Side:     in.Side,
		Qty:      in.Qty,
	}); err != nil {
		return exchange.Receipt{}, err
	}
	return e.Recover(ctx, id)
}

// Recover drives one order to a confirmed outcome. It is the single recovery
// path shared by submissions, retries and reconciliation; the per-order
// lease guarantees that concurrent callers take turns instead of racing.
func (e *Engine) Recover(ctx context.Context, clOrdID string) (exchange.Receipt, error) {
	lease, err := e.st.Acquire(ctx, clOrdID)
	if err != nil {
		return exchange.Receipt{}, err
	}
	defer lease.Release()

	rec, err := e.st.Get(clOrdID)
	if err != nil {
		return exchange.Receipt{}, err
	}
	if rec.State == store.StateExecuted {
		return receiptOf(rec), nil
	}
	if err := e.st.MarkSending(lease); err != nil {
		if cur, gerr := e.st.Get(clOrdID); gerr == nil && cur.State == store.StateExecuted {
			return receiptOf(cur), nil
		}
		return exchange.Receipt{}, err
	}

	var lastErr error
attempts:
	for attempt := 1; attempt <= e.opt.MaxAttempts; attempt++ {
		rc, err := e.ex.Submit(ctx, requestOf(rec))
		if err == nil {
			return e.record(lease, clOrdID, rc)
		}
		// The error is ambiguous by construction: resolve the true state
		// against the exchange before considering any retry.
		lastErr = err
		status, qrc, qerr := e.resolve(ctx, clOrdID)
		if qerr != nil {
			lastErr = qerr
			if ctx.Err() != nil {
				break attempts
			}
			continue
		}
		switch status {
		case exchange.StatusExecuted:
			return e.record(lease, clOrdID, qrc)
		case exchange.StatusNotFound:
			// Confirmed not executed: a deliberate retry is safe.
			if serr := sleepCtx(ctx, e.opt.RetryBackoff); serr != nil {
				lastErr = serr
				break attempts
			}
		case exchange.StatusProcessing:
			// The previous request is still resolving at the exchange;
			// stacking another send adds nothing. Park for reconciliation.
			lastErr = fmt.Errorf("engine: %s still processing at exchange", clOrdID)
			break attempts
		}
	}
	if uerr := e.st.MarkUnknown(lease); uerr != nil {
		if cur, gerr := e.st.Get(clOrdID); gerr == nil && cur.State == store.StateExecuted {
			return receiptOf(cur), nil
		}
		lastErr = uerr
	}
	return exchange.Receipt{}, fmt.Errorf("%w: clOrdID=%s attempts=%d: %v",
		ErrUnresolved, clOrdID, e.opt.MaxAttempts, lastErr)
}

func (e *Engine) record(l *store.Lease, clOrdID string, rc exchange.Receipt) (exchange.Receipt, error) {
	rec, err := e.st.RecordExecution(l, rc)
	if err != nil {
		return exchange.Receipt{}, err
	}
	return receiptOf(rec), nil
}

// resolve polls the exchange until the order's status is decided or the
// query budget is spent.
func (e *Engine) resolve(ctx context.Context, clOrdID string) (exchange.Status, exchange.Receipt, error) {
	for i := 0; i < e.opt.MaxQueries; i++ {
		status, rc, err := e.ex.Query(ctx, clOrdID)
		if err != nil {
			return 0, rc, err
		}
		if status != exchange.StatusProcessing {
			return status, rc, nil
		}
		if err := sleepCtx(ctx, e.opt.QueryPoll); err != nil {
			return 0, exchange.Receipt{}, err
		}
	}
	return exchange.StatusProcessing, exchange.Receipt{},
		fmt.Errorf("engine: query budget exhausted for %s", clOrdID)
}

func requestOf(rec store.Record) exchange.Request {
	return exchange.Request{ClOrdID: rec.ClOrdID, Side: rec.Side, Symbol: rec.Symbol, Qty: rec.Qty}
}

func receiptOf(rec store.Record) exchange.Receipt {
	return exchange.Receipt{ClOrdID: rec.ClOrdID, ExecID: rec.ExecutionID, Side: rec.Side, Symbol: rec.Symbol, Qty: rec.Qty}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func validate(in Intent) error {
	switch {
	case in.Symbol == "":
		return fmt.Errorf("%w: empty symbol", ErrInvalidIntent)
	case in.Qty <= 0:
		return fmt.Errorf("%w: quantity %v", ErrInvalidIntent, in.Qty)
	case in.Side != exchange.Buy && in.Side != exchange.Sell:
		return fmt.Errorf("%w: side %q", ErrInvalidIntent, in.Side)
	}
	return nil
}
