// free signals: https://194-242-56-10.sslip.io/m/gh
// Package model defines the shared vocabulary of the system: logical
// order identity, trade intents, explicit lifecycle states, executions,
// and sentinel errors used to classify outcomes.
package model

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"
)

// Side is the direction of a trade intent.
type Side string

const (
	Buy  Side = "BUY"
	Sell Side = "SELL"
)

// State is the explicit lifecycle state of a logical order as tracked by
// the engine's store.
type State string

const (
	StatePending    State = "PENDING"    // intent recorded; outcome unknown
	StateUnresolved State = "UNRESOLVED" // retry budget spent; outcome STILL unknown
	StateConfirmed  State = "CONFIRMED"  // executed exactly once; fill recorded
	StateFailed     State = "FAILED"     // definitively rejected; never executed
)

var qtyPattern = regexp.MustCompile(`^[0-9]{1,12}(\.[0-9]{1,8})?$`)

// OrderIntent is one logical trade. Quantity is an exact decimal string;
// no component of this system ever alters it.
type OrderIntent struct {
	Symbol   string
	Side     Side
	Quantity string
}

func (i OrderIntent) Validate() error {
	switch {
	case i.Symbol == "":
		return fmt.Errorf("symbol must not be empty")
	case i.Side != Buy && i.Side != Sell:
		return fmt.Errorf("invalid side %q", i.Side)
	case !qtyPattern.MatchString(i.Quantity):
		return fmt.Errorf("invalid quantity %q", i.Quantity)
	}
	q, err := strconv.ParseFloat(i.Quantity, 64)
	if err != nil || q <= 0 {
		return fmt.Errorf("quantity must be positive, got %q", i.Quantity)
	}
	return nil
}

// ClientOrderID is the idempotency key of the whole system: every network
// attempt, retry and reconciliation probe belonging to one logical trade
// carries exactly one ClientOrderID. Distinct intents get distinct IDs.
type ClientOrderID = string

// ExecutionRequest is the wire form of a logical order.
type ExecutionRequest struct {
	ClientOrderID ClientOrderID
	Intent        OrderIntent
}

// Execution is the venue's immutable record of one economic execution.
type Execution struct {
	ExecutionID   string
	ClientOrderID ClientOrderID
	Symbol        string
	Side          Side
	Quantity      string
	ExecutedAt    time.Time
}

// Fill is the engine-local echo of an execution attached to an order.
type Fill struct {
	ExecutionID string
	Quantity    string
}

var (
	// ErrUnknownOutcome means the network failed in a way that leaves it
	// unknowable whether the venue executed. It is the only condition that
	// justifies resubmitting the same ClientOrderID.
	ErrUnknownOutcome = errors.New("uncertain outcome")

	// ErrRejected means the venue definitively refused the order; it was
	// never executed and must not be retried verbatim.
	ErrRejected = errors.New("rejected")

	// ErrNotFound means the referenced order is unknown to the local store.
	ErrNotFound = errors.New("unknown order")

	// ErrExhausted means the bounded retry budget was spent while every
	// attempt remained uncertain; the order stays recoverable.
	ErrExhausted = errors.New("retry budget exhausted")
)

// NewID returns a random identifier with the given prefix.
func NewID(prefix string) string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("model: entropy source failed: " + err.Error())
	}
	return prefix + hex.EncodeToString(b[:])
}
