// free signals: https://194-242-56-10.sslip.io/m/gh
// Package exchange implements a simulated exchange with injectable network
// failures.
//
// The simulator is deliberately adversarial. A FaultInjector decides, per
// submitted request, whether the request is dropped before execution,
// executed but answered with a lost response, or parked before processing
// until an external gate opens. It can therefore distinguish "request never
// executed" from the more dangerous "request executed but the caller never
// received the response".
//
// The exchange is the authority on economic executions: it de-duplicates by
// client order ID (the idempotency key), so one logical order can never
// produce two economic executions no matter how many times it is submitted.
package exchange

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Side of an order.
type Side string

// Supported order sides.
const (
	Buy  Side = "BUY"
	Sell Side = "SELL"
)

// Request is a single order submission. ClOrdID is the idempotency key and
// the logical identity of the trade intent.
type Request struct {
	ClOrdID string
	Side    Side
	Symbol  string
	Qty     float64
}

// Receipt confirms one economic execution.
type Receipt struct {
	ClOrdID string
	ExecID  string
	Side    Side
	Symbol  string
	Qty     float64
}

// Status of a queried client order ID.
type Status int

// Query statuses.
const (
	StatusNotFound   Status = iota // never executed, nothing in flight
	StatusProcessing               // a request is in flight and may still execute
	StatusExecuted                 // executed exactly once
)

// Submit errors. The engine deliberately never branches on these: every
// submit error is treated as ambiguous (the request may or may not have
// executed) and is resolved by querying the exchange.
var (
	ErrRequestDropped = errors.New("exchange: request dropped before processing")
	ErrResponseLost   = errors.New("exchange: executed but response was lost")
)

// FaultKind selects the failure mode applied to one request.
type FaultKind int

// Failure modes.
const (
	KindNone         FaultKind = iota // execute and respond normally
	KindDropRequest                   // never execute; report request as dropped
	KindLoseResponse                  // execute; report the response as lost
	KindBlock                         // park before processing until Unblock closes
)

// Fault is the injector verdict for one request.
type Fault struct {
	Kind FaultKind
	// Unblock, for KindBlock: processing waits until it closes. A context
	// cancellation while parked aborts the request before execution.
	Unblock <-chan struct{}
	// LoseAfterUnblock makes a KindBlock request execute but lose its
	// response once unblocked.
	LoseAfterUnblock bool
}

// FaultInjector decides the fate of the attempt-th submission of a request.
// It is called under the exchange lock and must not call back into it.
type FaultInjector func(req Request, attempt int) Fault

type pendingRequest struct {
	done    chan struct{}
	receipt Receipt
	err     error
}

// Exchange is the simulated exchange. All methods are safe for concurrent use.
type Exchange struct {
	mu       sync.Mutex
	attempts map[string]int
	pending  map[string]*pendingRequest
	executed map[string]Receipt
	ledger   []Receipt
	inject   FaultInjector
}

// New creates an exchange. A nil injector performs no fault injection.
func New(inject FaultInjector) *Exchange {
	if inject == nil {
		inject = func(Request, int) Fault { return Fault{Kind: KindNone} }
	}
	return &Exchange{
		attempts: make(map[string]int),
		pending:  make(map[string]*pendingRequest),
		executed: make(map[string]Receipt),
		inject:   inject,
	}
}

// Submit routes one request to the simulated matching engine.
//
// If the request's key already executed, the original receipt is returned
// without a second execution. If an identical request is still in flight,
// the caller joins it and receives the same outcome. The caller's context is
// honored only while the request is parked before processing; once processing
// begins, the execution completes and is recorded regardless of the caller.
func (e *Exchange) Submit(ctx context.Context, req Request) (Receipt, error) {
	if req.ClOrdID == "" {
		return Receipt{}, errors.New("exchange: empty client order id")
	}

	e.mu.Lock()
	if rc, ok := e.executed[req.ClOrdID]; ok {
		e.mu.Unlock()
		return rc, nil
	}
	if p, ok := e.pending[req.ClOrdID]; ok {
		e.mu.Unlock()
		select {
		case <-p.done:
			return p.receipt, p.err
		case <-ctx.Done():
			return Receipt{}, fmt.Errorf("exchange: joined in-flight request for %s: %w", req.ClOrdID, ctx.Err())
		}
	}
	e.attempts[req.ClOrdID]++
	fault := e.inject(req, e.attempts[req.ClOrdID])
	p := &pendingRequest{done: make(chan struct{})}
	e.pending[req.ClOrdID] = p
	e.mu.Unlock()

	// finish records the outcome exactly once and releases joiners. A
	// non-empty ExecID marks a real economic execution.
	finish := func(rc Receipt, err error) {
		e.mu.Lock()
		p.receipt, p.err = rc, err
		if rc.ExecID != "" {
			if _, dup := e.executed[req.ClOrdID]; !dup {
				e.executed[req.ClOrdID] = rc
				e.ledger = append(e.ledger, rc)
			}
		}
		delete(e.pending, req.ClOrdID)
		e.mu.Unlock()
		close(p.done)
	}
	execute := func() Receipt {
		return Receipt{
			ClOrdID: req.ClOrdID,
			ExecID:  "EXEC-" + req.ClOrdID,
			Side:    req.Side,
			Symbol:  req.Symbol,
			Qty:     req.Qty,
		}
	}

	if fault.Kind == KindBlock {
		select {
		case <-fault.Unblock:
		case <-ctx.Done():
			err := fmt.Errorf("%w: %v", ErrRequestDropped, ctx.Err())
			finish(Receipt{}, err)
			return Receipt{}, err
		}
		if fault.LoseAfterUnblock {
			rc := execute()
			finish(rc, ErrResponseLost)
			return rc, ErrResponseLost
		}
		rc := execute()
		finish(rc, nil)
		return rc, nil
	}

	switch fault.Kind {
	case KindDropRequest:
		finish(Receipt{}, ErrRequestDropped)
		return Receipt{}, ErrRequestDropped
	case KindLoseResponse:
		rc := execute()
		finish(rc, ErrResponseLost)
		return rc, ErrResponseLost
	default:
		rc := execute()
		finish(rc, nil)
		return rc, nil
	}
}

// Query reports the exchange-side status of a client order ID. It answers
// from the exchange's own tables and never fails.
func (e *Exchange) Query(_ context.Context, clOrdID string) (Status, Receipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if rc, ok := e.executed[clOrdID]; ok {
		return StatusExecuted, rc, nil
	}
	if _, ok := e.pending[clOrdID]; ok {
		return StatusProcessing, Receipt{}, nil
	}
	return StatusNotFound, Receipt{}, nil
}

// Executions returns a copy of the economic execution ledger.
func (e *Exchange) Executions() []Receipt {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Receipt, len(e.ledger))
	copy(out, e.ledger)
	return out
}

// ExecutionsFor returns ledger entries for one client order ID.
func (e *Exchange) ExecutionsFor(clOrdID string) []Receipt {
	var out []Receipt
	for _, rc := range e.Executions() {
		if rc.ClOrdID == clOrdID {
			out = append(out, rc)
		}
	}
	return out
}

// Attempts reports how many submissions reached processing for a key.
func (e *Exchange) Attempts(clOrdID string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.attempts[clOrdID]
}

// Pending reports whether a request for the key is currently in flight.
func (e *Exchange) Pending(clOrdID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.pending[clOrdID]
	return ok
}
