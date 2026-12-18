package simulate

import (
	"sort"
	"testing"
	"time"

	"eventpipe/ingest"
)

var start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestGenerateIsDeterministic(t *testing.T) {
	a, ta := Generate(7, 200, 10, start)
	b, tb := Generate(7, 200, 10, start)
	if len(a) != len(b) || ta.Sessions != tb.Sessions || ta.RevenueCents != tb.RevenueCents {
		t.Fatal("same seed, different output")
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("event %d differs", i)
		}
	}
	if c, _ := Generate(8, 200, 10, start); len(c) == len(a) && c[0] == a[0] {
		t.Fatal("different seeds gave the same events")
	}
}

func TestEveryEventIsValidAndUnique(t *testing.T) {
	events, truth := Generate(1, 300, 10, start)
	now := start.UnixMilli() + 11*86400000
	ids := map[string]bool{}
	for i, e := range events {
		if err := e.Validate(now); err != nil {
			t.Fatalf("event %d invalid: %v", i, err)
		}
		if ids[e.EventID] {
			t.Fatalf("duplicate id %s", e.EventID)
		}
		ids[e.EventID] = true
		if i > 0 && e.TS < events[i-1].TS {
			t.Fatal("events are not in time order")
		}
	}
	if truth.Events != len(events) {
		t.Fatalf("truth says %d events, generated %d", truth.Events, len(events))
	}
}

// The truth must agree with an independent recount from the events alone.
func TestTruthMatchesARecount(t *testing.T) {
	events, truth := Generate(3, 400, 12, start)
	byUser := map[string][]ingest.Event{}
	types := map[string]int{}
	var revenue int64
	for _, e := range events {
		byUser[e.UserID] = append(byUser[e.UserID], e)
		types[e.Type]++
		revenue += int64(e.Amount*100 + 0.5)
	}
	sessions, withPurchase := 0, 0
	for _, list := range byUser {
		sort.Slice(list, func(i, j int) bool { return list[i].TS < list[j].TS })
		bought := false
		for i, e := range list {
			if i == 0 || e.TS-list[i-1].TS > SessionGap {
				sessions++
				if bought {
					withPurchase++
				}
				bought = false
			}
			bought = bought || e.Type == ingest.Purchase
		}
		if bought {
			withPurchase++
		}
	}
	if sessions != truth.Sessions {
		t.Errorf("sessions: recount %d, truth %d", sessions, truth.Sessions)
	}
	if withPurchase != truth.SessionsWithPurchase {
		t.Errorf("sessions with purchase: recount %d, truth %d", withPurchase, truth.SessionsWithPurchase)
	}
	if revenue != truth.RevenueCents {
		t.Errorf("revenue: recount %d, truth %d", revenue, truth.RevenueCents)
	}
	if len(byUser) != truth.Users {
		t.Errorf("users: recount %d, truth %d", len(byUser), truth.Users)
	}
	for k, v := range types {
		if truth.ByType[k] != v {
			t.Errorf("type %s: recount %d, truth %d", k, v, truth.ByType[k])
		}
	}
	daily := 0
	for _, d := range truth.Daily {
		daily += d.Sessions
	}
	if daily != truth.Sessions {
		t.Errorf("daily sessions sum to %d, total %d", daily, truth.Sessions)
	}
}

func TestFunnelNarrows(t *testing.T) {
	_, truth := Generate(1, 500, 10, start)
	if !(truth.Sessions > truth.SessionsWithProductView && truth.SessionsWithProductView > truth.SessionsWithCart && truth.SessionsWithCart > truth.SessionsWithPurchase && truth.SessionsWithPurchase > 0) {
		t.Fatalf("funnel %d > %d > %d > %d", truth.Sessions, truth.SessionsWithProductView, truth.SessionsWithCart, truth.SessionsWithPurchase)
	}
}

func TestDisorderKeepsEveryEventAndAddsDuplicates(t *testing.T) {
	events, _ := Generate(1, 200, 10, start)
	messy := Disorder(events, 2, 50, 0.1)
	if len(messy) <= len(events) {
		t.Fatal("no duplicates added")
	}
	count := map[string]int{}
	inOrder := true
	for i, e := range messy {
		count[e.EventID]++
		if i > 0 && e.TS < messy[i-1].TS {
			inOrder = false
		}
	}
	if len(count) != len(events) {
		t.Fatalf("%d distinct events after disorder, want %d", len(count), len(events))
	}
	if inOrder {
		t.Fatal("events were not shuffled")
	}
	if same := Disorder(events, 2, 1, 0); len(same) != len(events) || same[10] != events[10] {
		t.Fatal("window 1 and no duplicates should change nothing")
	}
}
