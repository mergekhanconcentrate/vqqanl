// free signals: https://194-242-56-10.sslip.io/m/gh
package traderace

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
)

type OrderID string

type Side string

const (
	Buy  Side = "BUY"
	Sell Side = "SELL"
)

type OrderState string

const (
	StatePending    OrderState = "PENDING"
	StateRecovering OrderState = "RECOVERING"
	StateUncertain  OrderState = "UNCERTAIN"
	StateExecuted   OrderState = "EXECUTED"
)

const Satoshi int64 = 1

var (
	ErrOrderNotFound       = errors.New("logical order not found")
	ErrOrderIdentityClash  = errors.New("logical order ID reused with different intent")
	ErrIdempotencyConflict = errors.New("exchange idempotency key reused with different intent")
	ErrBeforeProcessing    = errors.New("request failed before exchange processing")
	ErrResponseLost        = errors.New("exchange response lost after processing")
	ErrRecoveryExhausted   = errors.New("recovery attempt limit exhausted")
)

// Intent is the immutable economic request. Quantity is expressed in the
// symbol's smallest supported base unit; BTC tests use satoshis.
type Intent struct {
	ID       OrderID
	Symbol   string
	Side     Side
	Quantity int64
}

func (i Intent) Validate() error {
	if strings.TrimSpace(string(i.ID)) == "" {
		return errors.New("order ID is required")
	}
	if strings.TrimSpace(i.Symbol) == "" {
		return errors.New("symbol is required")
	}
	if i.Side != Buy && i.Side != Sell {
		return fmt.Errorf("invalid side %q", i.Side)
	}
	if i.Quantity <= 0 {
		return fmt.Errorf("quantity must be positive, got %d", i.Quantity)
	}
	return nil
}

type Execution struct {
	ExchangeOrderID string
	Intent          Intent
	ExecutedAt      time.Time
}

type OrderRecord struct {
	Intent              Intent
	State               OrderState
	Attempts            int
	UncertaintyObserved bool
	LastError           string
	Execution           *Execution
}

// Strategy generates identity independently for each legitimate trade. It has
// no package-global state, so tests and separate strategy instances are isolated.
type Strategy struct {
	prefix string
	next   atomic.Uint64
}

func NewStrategy(instanceID string) (*Strategy, error) {
	instanceID = strings.TrimSpace(instanceID)
	if instanceID == "" {
		return nil, errors.New("strategy instance ID is required")
	}
	return &Strategy{prefix: instanceID}, nil
}

func (s *Strategy) Intent(symbol string, side Side, quantity int64) (Intent, error) {
	n := s.next.Add(1)
	i := Intent{
		ID:       OrderID(fmt.Sprintf("%s-%d", s.prefix, n)),
		Symbol:   symbol,
		Side:     side,
		Quantity: quantity,
	}
	if err := i.Validate(); err != nil {
		return Intent{}, err
	}
	return i, nil
}
