// Package exchange contains the simulated venue and the fault-injecting
// network that sits in front of it. The venue itself is honest; all
// uncertainty lives in the network layer.
package exchange

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"traderace/internal/model"
)

// Exchange is the venue-facing surface used by the engine and the
// reconciler. Implementations must be safe for concurrent use.
type Exchange interface {
	// Execute submits the logical order identified by ClientOrderID.
	Execute(ctx context.Context, req model.ExecutionRequest) (model.Execution, error)
	// Query reports whether the venue holds an execution for the ID.
	Query(ctx context.Context, id model.ClientOrderID) (model.Execution, bool, error)
}

// Sim is an in-memory venue whose execution ledger is keyed by client
// order ID. The ledger is written synchronously before Execute returns,
// so an execution exists durably even if the caller never sees the
// response. Replays of a known ID return the original execution with no
// new economic effect: this idempotent replay is what makes retries safe
// even when the venue definitely already executed.
type Sim struct {
	idgen func() string
	now   func() time.Time

	mu    sync.Mutex
	execs map[model.ClientOrderID]model.Execution
}

func NewSim() *Sim {
	return &Sim{
		idgen: func() string { return model.NewID("E-") },
		now:   time.Now,
		execs: make(map[model.ClientOrderID]model.Execution),
	}
}

func (s *Sim) Execute(_ context.Context, req model.ExecutionRequest) (model.Execution, error) {
	if err := req.Intent.Validate(); err != nil {
		return model.Execution{}, fmt.Errorf("%w: %s: %v", model.ErrRejected, req.ClientOrderID, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.execs[req.ClientOrderID]; ok {
		return e, nil // idempotent replay of an existing economic execution
	}
	e := model.Execution{
		ExecutionID:   s.idgen(),
		ClientOrderID: req.ClientOrderID,
		Symbol:        req.Intent.Symbol,
		Side:          req.Intent.Side,
		Quantity:      req.Intent.Quantity,
		ExecutedAt:    s.now(),
	}
	s.execs[req.ClientOrderID] = e
	return e, nil
}

func (s *Sim) Query(_ context.Context, id model.ClientOrderID) (model.Execution, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.execs[id]
	return e, ok, nil
}

// ExecCount reports how many distinct economic executions exist.
func (s *Sim) ExecCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.execs)
}

// Executions returns a deterministic snapshot of the ledger.
func (s *Sim) Executions() []model.Execution {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]model.Execution, 0, len(s.execs))
	for _, e := range s.execs {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ExecutionID < out[j].ExecutionID })
	return out
}
