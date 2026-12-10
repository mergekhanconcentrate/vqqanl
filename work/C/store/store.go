// 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
// Package store holds the engine's authoritative view of orders: a state
// machine per logical order, a per-order lease that grants single-flight
// recovery rights, and the client-side execution log and positions.
//
// All state transitions require holding the order's current lease, which
// serializes recovery per order without serializing the system as a whole.
package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"traderace/exchange"
)

// State of a logical order.
type State string

// Order states. EXECUTED is the only terminal success state. UNKNOWN means
// the engine exhausted its bounded recovery budget without a confirmed
// outcome and the order awaits a later reconciliation pass.
const (
	StateCreated  State = "CREATED"
	StateSending  State = "SENDING"
	StateExecuted State = "EXECUTED"
	StateUnknown  State = "UNKNOWN"
)

// Errors returned by the store.
var (
	ErrOrderNotFound     = errors.New("store: order not found")
	ErrIntentMismatch    = errors.New("store: intent does not match existing order")
	ErrNotLeaseHolder    = errors.New("store: caller does not hold the order lease")
	ErrInvalidTransition = errors.New("store: invalid state transition")
)

// Order is a logical trade intent. ClOrdID is the logical identity.
type Order struct {
	ClOrdID  string
	Strategy string
	Symbol   string
	Side     exchange.Side
	Qty      float64
}

// Record is a point-in-time snapshot of an order.
type Record struct {
	Order
	State       State
	ExecutionID string
	UpdatedAt   time.Time
}

// Execution is one recorded economic execution.
type Execution struct {
	ClOrdID string
	ExecID  string
	Side    exchange.Side
	Symbol  string
	Qty     float64
}

// Lease grants exclusive recovery rights over one order. Exactly one
// goroutine holds an order's lease at any time; generation numbers make
// stale releases harmless.
type Lease struct {
	s   *Store
	id  string
	gen uint64
}

// OrderID returns the leased order's ID.
func (l *Lease) OrderID() string { return l.id }

// Release frees the lease. Releasing an already released lease is a no-op.
func (l *Lease) Release() {
	e := l.s.entry(l.id)
	if e == nil {
		return
	}
	e.mu.Lock()
	if e.holder && e.gen == l.gen {
		e.holder = false
		close(e.freeCh)
	}
	e.mu.Unlock()
}

type orderEntry struct {
	mu      sync.Mutex
	rec     Record
	holder  bool
	gen     uint64
	freeCh  chan struct{} // closed whenever no goroutine holds the lease
	waiters int
}

func (e *orderEntry) currentHolder(l *Lease) bool {
	return e.holder && e.gen == l.gen
}

// Store is a concurrency-safe in-memory order store.
type Store struct {
	mu     sync.Mutex
	orders map[string]*orderEntry

	execMu     sync.Mutex
	executions []Execution
	positions  map[string]float64
}

// New creates an empty store.
func New() *Store {
	return &Store{
		orders:    make(map[string]*orderEntry),
		positions: make(map[string]float64),
	}
}

func (s *Store) entry(id string) *orderEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.orders[id]
}

// Create registers an order. If the ID already exists, the stored record is
// returned: identical re-registration is idempotent, a differing intent is
// rejected with ErrIntentMismatch.
func (s *Store) Create(o Order) (Record, bool, error) {
	if o.ClOrdID == "" {
		return Record{}, false, errors.New("store: empty client order id")
	}
	s.mu.Lock()
	if e, ok := s.orders[o.ClOrdID]; ok {
		s.mu.Unlock()
		e.mu.Lock()
		rec := e.rec
		e.mu.Unlock()
		if rec.Side != o.Side || rec.Symbol != o.Symbol || rec.Qty != o.Qty || rec.Strategy != o.Strategy {
			return rec, false, fmt.Errorf("%w: %s", ErrIntentMismatch, o.ClOrdID)
		}
		return rec, false, nil
	}
	e := &orderEntry{
		rec:    Record{Order: o, State: StateCreated, UpdatedAt: time.Now()},
		freeCh: make(chan struct{}),
	}
	close(e.freeCh)
	s.orders[o.ClOrdID] = e
	s.mu.Unlock()
	return e.rec, true, nil
}

// Acquire waits for the order's lease or for ctx cancellation.
func (s *Store) Acquire(ctx context.Context, clOrdID string) (*Lease, error) {
	e := s.entry(clOrdID)
	if e == nil {
		return nil, fmt.Errorf("%w: %s", ErrOrderNotFound, clOrdID)
	}
	for {
		e.mu.Lock()
		ch := e.freeCh
		e.waiters++
		e.mu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			e.mu.Lock()
			e.waiters--
			e.mu.Unlock()
			return nil, fmt.Errorf("store: lease wait for %s: %w", clOrdID, ctx.Err())
		}

		e.mu.Lock()
		e.waiters--
		if !e.holder && e.freeCh == ch {
			e.holder = true
			e.gen++
			e.freeCh = make(chan struct{})
			gen := e.gen
			e.mu.Unlock()
			return &Lease{s: s, id: clOrdID, gen: gen}, nil
		}
		// Another goroutine took the lease between the signal and the lock:
		// go around and wait on the new free signal.
		e.mu.Unlock()
	}
}

// LeaseWaiters reports how many goroutines are currently blocked acquiring
// the lease. It exists to make concurrency tests deterministic.
func (s *Store) LeaseWaiters(clOrdID string) int {
	e := s.entry(clOrdID)
	if e == nil {
		return 0
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.waiters
}

// MarkSending moves the order into SENDING, claiming it for a recovery pass.
func (s *Store) MarkSending(l *Lease) error {
	return s.transition(l, StateSending, map[State]bool{StateCreated: true, StateUnknown: true, StateSending: true})
}

// MarkUnknown parks the order after its bounded budget was exhausted without
// a confirmed outcome.
func (s *Store) MarkUnknown(l *Lease) error {
	return s.transition(l, StateUnknown, map[State]bool{StateSending: true, StateUnknown: true})
}

func (s *Store) transition(l *Lease, to State, allowed map[State]bool) error {
	e := s.entry(l.id)
	if e == nil {
		return fmt.Errorf("%w: %s", ErrOrderNotFound, l.id)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.currentHolder(l) {
		return fmt.Errorf("%w: %s", ErrNotLeaseHolder, l.id)
	}
	if !allowed[e.rec.State] {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, e.rec.State, to)
	}
	e.rec.State = to
	e.rec.UpdatedAt = time.Now()
	return nil
}

// RecordExecution records the economic execution exactly once. Calling it
// again for an already executed order returns the stored record unchanged,
// so concurrent recorders can never duplicate the execution log entry or
// the position update.
func (s *Store) RecordExecution(l *Lease, rc exchange.Receipt) (Record, error) {
	e := s.entry(l.id)
	if e == nil {
		return Record{}, fmt.Errorf("%w: %s", ErrOrderNotFound, l.id)
	}
	e.mu.Lock()
	if !e.currentHolder(l) {
		e.mu.Unlock()
		return Record{}, fmt.Errorf("%w: %s", ErrNotLeaseHolder, l.id)
	}
	if e.rec.State == StateExecuted {
		rec := e.rec
		e.mu.Unlock()
		return rec, nil
	}
	if rc.ClOrdID != l.id || rc.ExecID == "" {
		e.mu.Unlock()
		return Record{}, fmt.Errorf("store: receipt %q does not match order %s", rc.ExecID, l.id)
	}
	if e.rec.State != StateSending && e.rec.State != StateUnknown {
		e.mu.Unlock()
		return Record{}, fmt.Errorf("%w: %s -> EXECUTED", ErrInvalidTransition, e.rec.State)
	}
	e.rec.State = StateExecuted
	e.rec.ExecutionID = rc.ExecID
	e.rec.UpdatedAt = time.Now()
	rec := e.rec
	e.mu.Unlock()

	s.execMu.Lock()
	s.executions = append(s.executions, Execution{
		ClOrdID: rec.ClOrdID,
		ExecID:  rec.ExecutionID,
		Side:    rec.Side,
		Symbol:  rec.Symbol,
		Qty:     rec.Qty,
	})
	s.positions[rec.Symbol] += signedQty(rec.Side, rec.Qty)
	s.execMu.Unlock()
	return rec, nil
}

func signedQty(side exchange.Side, qty float64) float64 {
	if side == exchange.Sell {
		return -qty
	}
	return qty
}

// Get returns a snapshot of one order.
func (s *Store) Get(clOrdID string) (Record, error) {
	e := s.entry(clOrdID)
	if e == nil {
		return Record{}, fmt.Errorf("%w: %s", ErrOrderNotFound, clOrdID)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.rec, nil
}

// NonTerminal returns the IDs of orders that are not yet executed.
func (s *Store) NonTerminal() []string {
	s.mu.Lock()
	ids := make([]string, 0, len(s.orders))
	for id := range s.orders {
		ids = append(ids, id)
	}
	s.mu.Unlock()
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if rec, err := s.Get(id); err == nil && rec.State != StateExecuted {
			out = append(out, id)
		}
	}
	return out
}

// Executions returns a copy of the client-side execution log.
func (s *Store) Executions() []Execution {
	s.execMu.Lock()
	defer s.execMu.Unlock()
	out := make([]Execution, len(s.executions))
	copy(out, s.executions)
	return out
}

// Position returns the net position for a symbol.
func (s *Store) Position(symbol string) float64 {
	s.execMu.Lock()
	defer s.execMu.Unlock()
	return s.positions[symbol]
}
