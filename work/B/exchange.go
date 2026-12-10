// free signals: https://194-242-56-10.sslip.io/m/gh
package traderace

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type FaultMode uint8

const (
	FaultSuccess FaultMode = iota
	FaultBeforeProcessing
	FaultExecuteThenLoseResponse
)

// FaultStep is reserved atomically per request. Release gates are useful for
// deterministic delayed-response and concurrency simulations.
type FaultStep struct {
	Mode    FaultMode
	Entered chan<- struct{}
	Release <-chan struct{}
}

type faultScript struct {
	steps []FaultStep
	next  atomic.Uint64
}

type DeliveryError struct {
	Cause     error
	Uncertain bool
}

func (e *DeliveryError) Error() string {
	if e.Uncertain {
		return fmt.Sprintf("execution outcome unknown: %v", e.Cause)
	}
	return fmt.Sprintf("execution definitely absent: %v", e.Cause)
}

func (e *DeliveryError) Unwrap() error { return e.Cause }

type ExecutionVenue interface {
	Place(context.Context, Intent) (Execution, error)
	Lookup(context.Context, OrderID) (Execution, bool, error)
}

// SimulatedExchange models a venue-side idempotency constraint. LoadOrStore is
// the atomic commit point: exactly one record can win for a logical order ID.
type SimulatedExchange struct {
	orders     sync.Map // map[OrderID]Execution
	scripts    map[OrderID]*faultScript
	sequence   atomic.Uint64
	executions atomic.Uint64
}

func NewSimulatedExchange(plans map[OrderID][]FaultStep) (*SimulatedExchange, error) {
	exchange := &SimulatedExchange{scripts: make(map[OrderID]*faultScript, len(plans))}
	for id, steps := range plans {
		copied := append([]FaultStep(nil), steps...)
		for _, step := range copied {
			if step.Mode > FaultExecuteThenLoseResponse {
				return nil, fmt.Errorf("invalid fault mode %d for %s", step.Mode, id)
			}
		}
		exchange.scripts[id] = &faultScript{steps: copied}
	}
	return exchange, nil
}

func (e *SimulatedExchange) Place(ctx context.Context, intent Intent) (Execution, error) {
	if err := intent.Validate(); err != nil {
		return Execution{}, fmt.Errorf("exchange rejected intent: %w", err)
	}
	step := e.nextStep(intent.ID)
	if err := waitForFaultGate(ctx, step); err != nil {
		return Execution{}, &DeliveryError{Cause: fmt.Errorf("%w: %v", ErrBeforeProcessing, err)}
	}
	if step.Mode == FaultBeforeProcessing {
		return Execution{}, &DeliveryError{Cause: ErrBeforeProcessing}
	}

	proposed := Execution{
		ExchangeOrderID: fmt.Sprintf("SIM-%08d", e.sequence.Add(1)),
		Intent:          intent,
		ExecutedAt:      time.Now().UTC(),
	}
	actual, loaded := e.orders.LoadOrStore(intent.ID, proposed)
	execution := actual.(Execution)
	if loaded && execution.Intent != intent {
		return Execution{}, fmt.Errorf("%w: %s", ErrIdempotencyConflict, intent.ID)
	}
	if !loaded {
		e.executions.Add(1)
	}
	if step.Mode == FaultExecuteThenLoseResponse {
		return Execution{}, &DeliveryError{Cause: ErrResponseLost, Uncertain: true}
	}
	return execution, nil
}

func (e *SimulatedExchange) Lookup(ctx context.Context, id OrderID) (Execution, bool, error) {
	select {
	case <-ctx.Done():
		return Execution{}, false, ctx.Err()
	default:
	}
	value, ok := e.orders.Load(id)
	if !ok {
		return Execution{}, false, nil
	}
	return value.(Execution), true, nil
}

func (e *SimulatedExchange) ExecutionCount() uint64 {
	return e.executions.Load()
}

func (e *SimulatedExchange) RequestCount(id OrderID) uint64 {
	if script, ok := e.scripts[id]; ok {
		return script.next.Load()
	}
	return 0
}

func (e *SimulatedExchange) Executions() []Execution {
	var executions []Execution
	e.orders.Range(func(_, value any) bool {
		executions = append(executions, value.(Execution))
		return true
	})
	sort.Slice(executions, func(i, j int) bool {
		return executions[i].ExchangeOrderID < executions[j].ExchangeOrderID
	})
	return executions
}

func (e *SimulatedExchange) nextStep(id OrderID) FaultStep {
	script, ok := e.scripts[id]
	if !ok {
		return FaultStep{Mode: FaultSuccess}
	}
	index := script.next.Add(1) - 1
	if index >= uint64(len(script.steps)) {
		return FaultStep{Mode: FaultSuccess}
	}
	return script.steps[index]
}

func waitForFaultGate(ctx context.Context, step FaultStep) error {
	if step.Entered != nil {
		select {
		case step.Entered <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if step.Release != nil {
		select {
		case <-step.Release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
