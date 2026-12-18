// Package simulate generates a clickstream with a known answer: alongside
// the events it returns the exact number of sessions, active users, purchases
// and revenue, so that the pipeline's output can be checked for equality
// rather than plausibility.
package simulate

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"time"

	"eventpipe/ingest"
)

// SessionGap is the idle time that ends a session, in milliseconds. The SQL
// in the batch pipeline uses the same constant.
const SessionGap = int64(30 * 60 * 1000)

// Day is the truth for one UTC date.
type Day struct {
	Events       int   `json:"events"`
	ActiveUsers  int   `json:"active_users"`
	Sessions     int   `json:"sessions"` // sessions that started on this date
	Purchases    int   `json:"purchases"`
	RevenueCents int64 `json:"revenue_cents"`
}

// Truth is what a correct pipeline must report for the generated events.
type Truth struct {
	Events                  int             `json:"events"`
	Users                   int             `json:"users"`
	Sessions                int             `json:"sessions"`
	ByType                  map[string]int  `json:"by_type"`
	RevenueCents            int64           `json:"revenue_cents"`
	SessionsWithProductView int             `json:"sessions_with_product_view"`
	SessionsWithCart        int             `json:"sessions_with_cart"`
	SessionsWithPurchase    int             `json:"sessions_with_purchase"`
	Daily                   map[string]*Day `json:"daily"`
}

func date(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02") }

// Generate simulates users over days starting at start (UTC midnight is
// sensible). Events are returned in time order with unique ids.
func Generate(seed int64, users, days int, start time.Time) ([]ingest.Event, Truth) {
	rng := rand.New(rand.NewSource(seed))
	begin, end := start.UnixMilli(), start.UnixMilli()+int64(days)*86400000
	truth := Truth{ByType: map[string]int{}, Daily: map[string]*Day{}}
	day := func(ms int64) *Day {
		d := truth.Daily[date(ms)]
		if d == nil {
			d = &Day{}
			truth.Daily[date(ms)] = d
		}
		return d
	}
	var events []ingest.Event
	next := 0
	for u := 0; u < users; u++ {
		user := fmt.Sprintf("u%06d", u)
		meanGapHours := math.Exp(rng.NormFloat64()*0.8 + 3.2) // how often this user comes back: about a day, widely spread
		t := begin + int64(rng.Float64()*float64(days)*0.6*86400000)
		churn := end
		if rng.Float64() < 0.5 { // half the users stop coming at some point
			churn = t + int64(rng.ExpFloat64()*5*86400000)
		}
		active := map[string]bool{}
		seen := false
		for t < end && t < churn {
			// one session
			truth.Sessions++
			day(t).Sessions++
			sawProduct, sawCart, bought := false, false, false
			state, product, price := ingest.PageView, "", int64(0)
			for n := 0; n < 30; n++ {
				e := ingest.Event{EventID: fmt.Sprintf("e%09d", next), UserID: user, TS: t, Type: state}
				next++
				switch state {
				case ingest.PageView:
					e.Page = fmt.Sprintf("/c/%d", rng.Intn(20))
				case ingest.ProductView:
					sawProduct = true
					e.ProductID = product
				case ingest.AddToCart:
					sawCart = true
					e.ProductID = product
				case ingest.Purchase:
					bought = true
					e.ProductID = product
					e.Amount = float64(price) / 100
					truth.RevenueCents += price
					day(t).RevenueCents += price
					day(t).Purchases++
				}
				events = append(events, e)
				truth.ByType[state]++
				d := day(t)
				d.Events++
				if !active[date(t)] {
					active[date(t)] = true
					d.ActiveUsers++
				}
				seen = true
				// what happens next
				roll := rng.Float64()
				switch {
				case state == ingest.PageView && roll < 0.45:
					state = ingest.ProductView
					id := rng.Intn(500)
					product, price = fmt.Sprintf("p%03d", id), int64(500+id*37%9500)
				case state == ingest.ProductView && roll < 0.25:
					state = ingest.AddToCart
				case state == ingest.AddToCart && roll < 0.4:
					state = ingest.Purchase
				default:
					if rng.Float64() < 0.3 {
						n = 30 // leave
					}
					state = ingest.PageView
				}
				gap := int64(1000 + rng.ExpFloat64()*45000)
				if gap > SessionGap-60000 {
					gap = SessionGap - 60000 // stay well inside the session
				}
				t += gap
				if t >= end {
					break
				}
			}
			if sawProduct {
				truth.SessionsWithProductView++
			}
			if sawCart {
				truth.SessionsWithCart++
			}
			if bought {
				truth.SessionsWithPurchase++
			}
			t += SessionGap + 60000 + int64(rng.ExpFloat64()*meanGapHours*3600000)
		}
		if seen {
			truth.Users++
		}
	}
	sort.SliceStable(events, func(i, j int) bool { return events[i].TS < events[j].TS })
	truth.Events = len(events)
	return events, truth
}

// Disorder returns the events as an unreliable network would deliver them:
// shuffled within windows of the given size, with a fraction sent twice. The
// duplicates are exact copies and land at a random later position.
func Disorder(events []ingest.Event, seed int64, window int, duplicate float64) []ingest.Event {
	rng := rand.New(rand.NewSource(seed))
	out := make([]ingest.Event, len(events), len(events)+int(float64(len(events))*duplicate)+1)
	copy(out, events)
	if window > 1 {
		for lo := 0; lo < len(out); lo += window {
			hi := lo + window
			if hi > len(out) {
				hi = len(out)
			}
			rng.Shuffle(hi-lo, func(i, j int) { out[lo+i], out[lo+j] = out[lo+j], out[lo+i] })
		}
	}
	n := len(out)
	for i := 0; i < n; i++ {
		if rng.Float64() < duplicate {
			out = append(out, out[i])
			j := i + rng.Intn(len(out)-i)
			out[len(out)-1], out[j] = out[j], out[len(out)-1]
		}
	}
	return out
}
