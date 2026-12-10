// free signals: https://194-242-56-10.sslip.io/m/gh
package traderace

import (
	"fmt"
	"sort"
	"sync"
)

type orderEntry struct {
	mu          sync.Mutex
	record      OrderRecord
	inFlight    int
	uncertainty bool
}

// OrderStore uses independently locked entries. Activity for one logical order
// does not serialize unrelated orders.
type OrderStore struct {
	orders sync.Map // map[OrderID]*orderEntry
}

func NewOrderStore() *OrderStore {
	return &OrderStore{}
}

func (s *OrderStore) Create(intent Intent) (OrderRecord, bool, error) {
	if err := intent.Validate(); err != nil {
		return OrderRecord{}, false, fmt.Errorf("validate intent: %w", err)
	}
	initial := OrderRecord{Intent: intent, State: StatePending}
	entry := &orderEntry{record: initial}
	actual, loaded := s.orders.LoadOrStore(intent.ID, entry)
	if !loaded {
		// Return the unpublished value: another goroutine may already have
		// acquired and changed the now-published entry.
		return initial, true, nil
	}

	existing := actual.(*orderEntry)
	existing.mu.Lock()
	defer existing.mu.Unlock()
	if existing.record.Intent != intent {
		return OrderRecord{}, false, fmt.Errorf("%w: %s", ErrOrderIdentityClash, intent.ID)
	}
	return cloneRecord(existing.record), false, nil
}

func (s *OrderStore) Get(id OrderID) (OrderRecord, error) {
	entry, ok := s.load(id)
	if !ok {
		return OrderRecord{}, fmt.Errorf("%w: %s", ErrOrderNotFound, id)
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return cloneRecord(entry.record), nil
}

func (s *OrderStore) BeginAttempt(id OrderID) (Intent, *Execution, error) {
	entry, ok := s.load(id)
	if !ok {
		return Intent{}, nil, fmt.Errorf("%w: %s", ErrOrderNotFound, id)
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.record.Execution != nil {
		execution := *entry.record.Execution
		return entry.record.Intent, &execution, nil
	}
	entry.inFlight++
	entry.record.Attempts++
	entry.record.State = StateRecovering
	return entry.record.Intent, nil, nil
}

func (s *OrderStore) FinishFailure(id OrderID, cause error, uncertain bool) error {
	entry, ok := s.load(id)
	if !ok {
		return fmt.Errorf("%w: %s", ErrOrderNotFound, id)
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.inFlight > 0 {
		entry.inFlight--
	}
	if entry.record.Execution != nil {
		return nil
	}
	entry.uncertainty = entry.uncertainty || uncertain
	entry.record.UncertaintyObserved = entry.uncertainty
	entry.record.LastError = cause.Error()
	switch {
	case entry.inFlight > 0:
		entry.record.State = StateRecovering
	case entry.uncertainty:
		entry.record.State = StateUncertain
	default:
		entry.record.State = StatePending
	}
	return nil
}

func (s *OrderStore) Complete(id OrderID, execution Execution) error {
	entry, ok := s.load(id)
	if !ok {
		return fmt.Errorf("%w: %s", ErrOrderNotFound, id)
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.inFlight > 0 {
		entry.inFlight--
	}
	if execution.Intent != entry.record.Intent {
		return fmt.Errorf("execution does not match stored intent %s", id)
	}
	if entry.record.Execution != nil {
		if *entry.record.Execution != execution {
			return fmt.Errorf("conflicting executions recorded for %s", id)
		}
		return nil
	}
	copyOfExecution := execution
	entry.record.Execution = &copyOfExecution
	entry.record.State = StateExecuted
	entry.record.LastError = ""
	return nil
}

func (s *OrderStore) Unresolved() []OrderRecord {
	var records []OrderRecord
	s.orders.Range(func(_, value any) bool {
		entry := value.(*orderEntry)
		entry.mu.Lock()
		if entry.record.Execution == nil {
			records = append(records, cloneRecord(entry.record))
		}
		entry.mu.Unlock()
		return true
	})
	sort.Slice(records, func(i, j int) bool {
		return records[i].Intent.ID < records[j].Intent.ID
	})
	return records
}

func (s *OrderStore) load(id OrderID) (*orderEntry, bool) {
	value, ok := s.orders.Load(id)
	if !ok {
		return nil, false
	}
	return value.(*orderEntry), true
}

func cloneRecord(record OrderRecord) OrderRecord {
	if record.Execution != nil {
		execution := *record.Execution
		record.Execution = &execution
	}
	return record
}
