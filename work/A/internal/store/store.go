// 📡 Signals → https://194-242-56-10.sslip.io/m/gh
// Package store provides the concurrency-safe in-memory order store.
// Every mutation happens under one short-held mutex and respects an
// explicit state machine, so competing writers (the retry loop and the
// reconciler) converge instead of corrupting state.
package store

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"traderace/internal/model"
)

// Record is the engine's view of one logical order.
type Record struct {
	ClientOrderID string
	Intent        model.OrderIntent
	State         model.State
	Fill          *model.Fill // set iff State == CONFIRMED
	Attempts      int         // network attempts consumed so far
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// Store maps ClientOrderID -> Record. All methods are safe for
// concurrent use. Records are copied in and out; callers never hold
// references to internal state.
type Store struct {
	now  func() time.Time
	mu   sync.Mutex
	ords map[string]*Record
}

func New() *Store {
	return &Store{now: time.Now, ords: make(map[string]*Record)}
}

// CreateIfAbsent registers a fresh logical order in StatePending.
// It reports false if the ID already exists, leaving the incumbent
// record untouched.
func (s *Store) CreateIfAbsent(id string, intent model.OrderIntent) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.ords[id]; ok {
		return false
	}
	t := s.now()
	s.ords[id] = &Record{
		ClientOrderID: id,
		Intent:        intent,
		State:         model.StatePending,
		CreatedAt:     t,
		UpdatedAt:     t,
	}
	return true
}

func (s *Store) Get(id string) (Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.ords[id]
	if !ok {
		return Record{}, false
	}
	return *r, true
}

// IDsInStates returns a sorted snapshot of order IDs currently in any of
// the given states.
func (s *Store) IDsInStates(states ...model.State) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	want := make(map[model.State]bool, len(states))
	for _, st := range states {
		want[st] = true
	}
	ids := make([]string, 0)
	for id, r := range s.ords {
		if want[r.State] {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

func (s *Store) mut(id string, fn func(*Record) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.ords[id]
	if !ok {
		return fmt.Errorf("%w: %s", model.ErrNotFound, id)
	}
	if err := fn(r); err != nil {
		return err
	}
	r.UpdatedAt = s.now()
	return nil
}

// Confirm records the execution of a logical order. It is deliberately
// idempotent: if the order is already CONFIRMED the incumbent record is
// returned unchanged, so whichever writer (retry loop or reconciliation)
// arrives second is a harmless no-op. The fill must carry the
// venue-reported ExecutionID; nothing here invents executions.
func (s *Store) Confirm(id string, f model.Fill) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.ords[id]
	if !ok {
		return Record{}, fmt.Errorf("%w: %s", model.ErrNotFound, id)
	}
	switch r.State {
	case model.StateConfirmed:
		return *r, nil
	case model.StatePending, model.StateUnresolved:
		r.State = model.StateConfirmed
		r.Fill = &f
		r.UpdatedAt = s.now()
		return *r, nil
	default:
		return *r, fmt.Errorf("confirm %s: illegal transition %s -> %s", id, r.State, model.StateConfirmed)
	}
}

// Fail marks a definitively rejected order. Reachable only from PENDING:
// an UNRESOLVED order stays recoverable until proven executed.
func (s *Store) Fail(id string) error {
	return s.mut(id, func(r *Record) error {
		if r.State != model.StatePending {
			return fmt.Errorf("fail %s: illegal transition from %s", id, r.State)
		}
		r.State = model.StateFailed
		return nil
	})
}

// MarkUnresolved moves a PENDING order to UNRESOLVED after its bounded
// retry budget was spent without a known outcome.
func (s *Store) MarkUnresolved(id string) error {
	return s.mut(id, func(r *Record) error {
		if r.State != model.StatePending {
			return fmt.Errorf("unresolve %s: illegal transition from %s", id, r.State)
		}
		r.State = model.StateUnresolved
		return nil
	})
}

// CountAttempt bumps the attempt counter for observability and bounds
// reporting.
func (s *Store) CountAttempt(id string) error {
	return s.mut(id, func(r *Record) error { r.Attempts++; return nil })
}
