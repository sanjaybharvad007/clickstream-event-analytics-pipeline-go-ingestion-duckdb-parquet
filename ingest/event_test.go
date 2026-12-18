package ingest

import (
	"math"
	"strings"
	"testing"
)

const testNow = int64(1767225600000) // 2026-01-01

func valid() Event {
	return Event{EventID: "e1", UserID: "u1", TS: testNow - 1000, Type: PageView, Page: "/"}
}

func TestValidateAcceptsEachType(t *testing.T) {
	for _, e := range []Event{
		valid(),
		{EventID: "e2", UserID: "u1", TS: testNow, Type: ProductView, ProductID: "p1"},
		{EventID: "e3", UserID: "u1", TS: testNow, Type: AddToCart, ProductID: "p1"},
		{EventID: "e4", UserID: "u1", TS: testNow, Type: Purchase, ProductID: "p1", Amount: 19.99},
	} {
		if err := e.Validate(testNow); err != nil {
			t.Errorf("%s rejected: %v", e.Type, err)
		}
	}
}

func TestValidateRejections(t *testing.T) {
	cases := []struct {
		name   string
		change func(*Event)
		want   error
	}{
		{"no id", func(e *Event) { e.EventID = "" }, ErrMissingID},
		{"no user", func(e *Event) { e.UserID = "" }, ErrMissingUser},
		{"long id", func(e *Event) { e.EventID = strings.Repeat("x", 200) }, ErrFieldTooBig},
		{"unknown type", func(e *Event) { e.Type = "refund" }, ErrBadType},
		{"too old", func(e *Event) { e.TS = 1000 }, ErrTooOld},
		{"far future", func(e *Event) { e.TS = testNow + 2*24*3600*1000 }, ErrInFuture},
		{"product view without product", func(e *Event) { e.Type = ProductView }, ErrNoProduct},
		{"purchase without amount", func(e *Event) { e.Type, e.ProductID = Purchase, "p" }, ErrBadAmount},
		{"negative purchase", func(e *Event) { e.Type, e.ProductID, e.Amount = Purchase, "p", -5 }, ErrBadAmount},
		{"NaN purchase", func(e *Event) { e.Type, e.ProductID, e.Amount = Purchase, "p", math.NaN() }, ErrBadAmount},
		{"amount on a page view", func(e *Event) { e.Amount = 3 }, ErrBadAmount},
	}
	for _, c := range cases {
		e := valid()
		c.change(&e)
		if err := e.Validate(testNow); err != c.want {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
}

func TestSmallClockSkewIsTolerated(t *testing.T) {
	e := valid()
	e.TS = testNow + 3600*1000 // a phone one hour ahead
	if err := e.Validate(testNow); err != nil {
		t.Fatal(err)
	}
}
