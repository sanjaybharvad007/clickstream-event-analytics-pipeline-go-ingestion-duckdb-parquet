// Package ingest is the HTTP collector: it validates events, makes them
// durable in an append-only log of segment files, and only then acknowledges.
package ingest

import (
	"errors"
	"math"
)

// Event is one thing a user did. Timestamps are milliseconds since the epoch.
type Event struct {
	EventID    string  `json:"event_id"`
	UserID     string  `json:"user_id"`
	TS         int64   `json:"ts"`
	Type       string  `json:"type"`
	Page       string  `json:"page,omitempty"`
	ProductID  string  `json:"product_id,omitempty"`
	Amount     float64 `json:"amount,omitempty"`
	ReceivedAt int64   `json:"received_at"`
}

// The event types the pipeline understands.
const (
	PageView    = "page_view"
	ProductView = "product_view"
	AddToCart   = "add_to_cart"
	Purchase    = "purchase"
)

const (
	minTS         = int64(1577836800000) // 2020-01-01: anything older is a clock error
	maxClockSkew  = int64(24 * 3600 * 1000)
	maxFieldBytes = 128
)

// Reasons an event is rejected. They are also the label values of the rejection counter.
var (
	ErrMissingID   = errors.New("missing_event_id")
	ErrMissingUser = errors.New("missing_user_id")
	ErrFieldTooBig = errors.New("field_too_long")
	ErrBadType     = errors.New("unknown_type")
	ErrTooOld      = errors.New("timestamp_too_old")
	ErrInFuture    = errors.New("timestamp_in_future")
	ErrBadAmount   = errors.New("bad_amount")
	ErrNoProduct   = errors.New("missing_product_id")
)

// Validate checks one event against the contract. now is in milliseconds.
func (e *Event) Validate(now int64) error {
	switch {
	case e.EventID == "":
		return ErrMissingID
	case e.UserID == "":
		return ErrMissingUser
	case len(e.EventID) > maxFieldBytes || len(e.UserID) > maxFieldBytes || len(e.Page) > maxFieldBytes || len(e.ProductID) > maxFieldBytes:
		return ErrFieldTooBig
	case e.TS < minTS:
		return ErrTooOld
	case e.TS > now+maxClockSkew:
		return ErrInFuture
	}
	switch e.Type {
	case PageView:
	case ProductView, AddToCart:
		if e.ProductID == "" {
			return ErrNoProduct
		}
	case Purchase:
		if e.ProductID == "" {
			return ErrNoProduct
		}
		if !(e.Amount > 0) || math.IsInf(e.Amount, 0) || e.Amount > 1e7 {
			return ErrBadAmount
		}
	default:
		return ErrBadType
	}
	if e.Type != Purchase && e.Amount != 0 {
		return ErrBadAmount
	}
	return nil
}
