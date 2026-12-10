// 📡 free trading signals — daily picks: https://194-242-56-10.sslip.io/m/gh
package exchange

import (
	"context"
	"fmt"
	"sync"
	"time"

	"traderace/internal/model"
)

// FaultScript is a deterministic, per-order network failure programme.
// All fields are keyed by client order ID.
type FaultScript struct {
	// FailBeforeExec: the first N Execute calls for the ID never reach
	// the venue (request lost in transit). The venue never sees them.
	FailBeforeExec map[string]int

	// DropAfterExec: for the first N Execute calls that DID reach the
	// venue (fresh execution or idempotent replay), the response is
	// destroyed. The economic effect exists; the caller never learns of it.
	DropAfterExec map[string]int

	// StallFirstResponse: the first response for the ID is held longer
	// than a caller's per-attempt deadline. The venue finished its work;
	// the caller times out not knowing that.
	StallFirstResponse map[string]time.Duration

	// FailQueries: the first N reconciliation probes for the ID fail.
	FailQueries map[string]int
}

// Flaky is a hostile network in front of an honest venue. It preserves —
// and is the only place that models — the crucial distinction between
// "never executed" and "executed but unanswered".
type Flaky struct {
	inner Exchange

	mu     sync.Mutex
	before map[string]int
	after  map[string]int
	qfail  map[string]int
	stall  map[string]time.Duration
}

func NewFlaky(inner Exchange, script FaultScript) *Flaky {
	return &Flaky{
		inner:  inner,
		before: cloneCounts(script.FailBeforeExec),
		after:  cloneCounts(script.DropAfterExec),
		qfail:  cloneCounts(script.FailQueries),
		stall:  cloneDurations(script.StallFirstResponse),
	}
}

func (f *Flaky) Execute(ctx context.Context, req model.ExecutionRequest) (model.Execution, error) {
	id := req.ClientOrderID

	if f.take(f.before, id) {
		return model.Execution{}, fmt.Errorf("%w: %s: request lost before reaching venue", model.ErrUnknownOutcome, id)
	}

	exec, err := f.inner.Execute(ctx, req)
	if err != nil {
		return exec, err
	}

	if d, ok := f.takeStall(id); ok {
		time.Sleep(d)
		if cerr := ctx.Err(); cerr != nil {
			return model.Execution{}, fmt.Errorf("%w: %s: response stalled past deadline (%v)", model.ErrUnknownOutcome, id, cerr)
		}
	}

	if f.take(f.after, id) {
		return model.Execution{}, fmt.Errorf("%w: %s: response lost after execution", model.ErrUnknownOutcome, id)
	}
	return exec, nil
}

func (f *Flaky) Query(ctx context.Context, id model.ClientOrderID) (model.Execution, bool, error) {
	if f.take(f.qfail, id) {
		return model.Execution{}, false, fmt.Errorf("%w: %s: probe lost", model.ErrUnknownOutcome, id)
	}
	return f.inner.Query(ctx, id)
}

func (f *Flaky) take(m map[string]int, id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if m[id] > 0 {
		m[id]--
		return true
	}
	return false
}

func (f *Flaky) takeStall(id string) (time.Duration, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.stall[id]
	if ok {
		delete(f.stall, id)
	}
	return d, ok
}

func cloneCounts(m map[string]int) map[string]int {
	out := make(map[string]int, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneDurations(m map[string]time.Duration) map[string]time.Duration {
	out := make(map[string]time.Duration, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
