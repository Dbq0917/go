package settlement

import (
	"fmt"
	"testing"
)

// TestIncidentReplay replays the settlement-gateway incident described
// in the task brief as an executable acceptance scenario:
//
//   - a batch contains many conforming orders and several copies of
//     the poisoned order with the bad column at every wire position
//     (the "different arrangements" probes),
//   - the gateway rejects every poisoned document as a whole and
//     stores nothing for them,
//   - reconciliation sees only complete, valid orders,
//   - upstream re-pushes each rejected document several times and the
//     outcome is identical every time with no row appearing.
func TestIncidentReplay(t *testing.T) {
	store := NewMemoryStore()
	var rejected int
	gateway := NewGateway(
		WithSink(store),
		WithRejectionObserver(func(*RejectError) { rejected++ }),
	)

	const validCount = 2000
	validMessages := make([][]byte, 0, validCount)
	for i := 0; i < validCount; i++ {
		overrides := map[string]string{
			"order_id":   fmt.Sprintf(`"ORD-BATCH-%06d"`, i),
			"batch_id":   `"BATCH-INCIDENT-20261210"`,
			"trace_id":   fmt.Sprintf(`"TRACE-BATCH-%06d"`, i),
			"account_no": fmt.Sprintf(`"6222%012d"`, i),
		}
		// Rotate the column arrangement for every order so key order is
		// proven irrelevant for accepted documents too.
		keys := rotateKeys(canonicalKeys(), i%len(canonicalKeys()))
		validMessages = append(validMessages, buildMessage(keys, overrides))
	}

	badMessages := make([][]byte, 0, len(canonicalKeys()))
	badIDs := make([]string, 0, len(canonicalKeys()))
	for position := 0; position < len(canonicalKeys()); position++ {
		badID := fmt.Sprintf("ORD-POISON-%02d", position)
		badIDs = append(badIDs, badID)
		keys := moveKeyToPosition(canonicalKeys(), "amount_cents", position)
		message := buildMessage(keys, map[string]string{
			"order_id":     fmt.Sprintf(`"%s"`, badID),
			"amount_cents": `"ILLEGAL-COLUMN-VALUE"`,
		})
		badMessages = append(badMessages, message)
	}

	// First push: the whole batch.
	for _, message := range validMessages {
		outcome := gateway.Ingest(message)
		if !outcome.Accepted || outcome.Rejection != nil {
			t.Fatalf("valid batch order rejected: %+v", outcome.Rejection)
		}
	}
	firstRejections := make([]*RejectError, len(badMessages))
	for i, message := range badMessages {
		outcome := gateway.Ingest(message)
		if outcome.Rejection == nil {
			t.Fatalf("poisoned arrangement %d was accepted", i)
		}
		if outcome.Rejection.Code != RejectFieldType || outcome.Rejection.Field != "amount_cents" {
			t.Fatalf("poisoned arrangement %d wrong rejection: %+v", i, outcome.Rejection)
		}
		firstRejections[i] = outcome.Rejection
	}

	// Reconciliation: exactly the valid orders are stored, every stored
	// order is complete and passes the business rules, and none of the
	// poisoned IDs (or any half row) is present.
	if store.Len() != validCount {
		t.Fatalf("reconciliation found %d rows, want %d", store.Len(), validCount)
	}
	for _, order := range store.Snapshot() {
		if rejection := DefaultValidateOrder(order); rejection != nil {
			t.Fatalf("stored order %s is not whole: %s", order.OrderID, rejection)
		}
	}
	for _, badID := range badIDs {
		if _, exists := store.Get(badID); exists {
			t.Fatalf("poisoned order %s must never be stored", badID)
		}
	}

	// Upstream re-pushes every rejected document five times, exactly as
	// in the incident; each replay must match the first rejection and
	// must not create a row.
	for i, message := range badMessages {
		for push := 0; push < 5; push++ {
			outcome := gateway.Ingest(message)
			if !SameRejection(firstRejections[i], outcome.Rejection) {
				t.Fatalf("poisoned arrangement %d push %d changed rejection:\nfirst=%v\nagain=%v",
					i, push, firstRejections[i], outcome.Rejection)
			}
			if outcome.Accepted || outcome.Order != nil {
				t.Fatalf("poisoned arrangement %d push %d produced an order", i, push)
			}
		}
	}
	if store.Len() != validCount {
		t.Fatalf("store size changed after re-pushes: %d rows", store.Len())
	}
	if rejected != len(badMessages)*(1+5) {
		t.Fatalf("observer counted %d rejections, want %d", rejected, len(badMessages)*6)
	}
}

// rotateKeys rotates the key order left by shift positions.
func rotateKeys(keys []string, shift int) []string {
	if shift <= 0 {
		return append([]string(nil), keys...)
	}
	shift %= len(keys)
	rotated := make([]string, 0, len(keys))
	rotated = append(rotated, keys[shift:]...)
	rotated = append(rotated, keys[:shift]...)
	return rotated
}

// TestRejectedBatchDoesNotAffectNeighborOrders ensures a poisoned order
// interleaved between healthy ones does not corrupt or skip its
// neighbors in the atomic pipeline (each document is independent).
func TestRejectedBatchDoesNotAffectNeighborOrders(t *testing.T) {
	store := NewMemoryStore()
	gateway := NewGateway(WithSink(store))

	healthyBefore := buildMessage(canonicalKeys(), map[string]string{
		"order_id": `"ORD-NEIGHBOR-BEFORE"`,
	})
	poisoned := buildMessage(canonicalKeys(), map[string]string{
		"order_id":     `"ORD-NEIGHBOR-POISON"`,
		"amount_cents": `"WRONG"`,
	})
	healthyAfter := buildMessage(canonicalKeys(), map[string]string{
		"order_id": `"ORD-NEIGHBOR-AFTER"`,
	})

	sequence := []struct {
		name    string
		message []byte
		accept  bool
	}{
		{name: "before", message: healthyBefore, accept: true},
		{name: "poison-1", message: poisoned, accept: false},
		{name: "after", message: healthyAfter, accept: true},
		{name: "poison-repush", message: poisoned, accept: false},
		{name: "after-repush", message: healthyAfter, accept: true},
	}
	for _, step := range sequence {
		outcome := gateway.Ingest(step.message)
		if step.accept {
			if !outcome.Accepted || outcome.Rejection != nil {
				t.Fatalf("%s: expected accepted, got %+v", step.name, outcome.Rejection)
			}
		} else if outcome.Rejection == nil || outcome.Rejection.Code != RejectFieldType {
			t.Fatalf("%s: expected field rejection, got %+v", step.name, outcome)
		}
	}

	if _, ok := store.Get("ORD-NEIGHBOR-BEFORE"); !ok {
		t.Fatal("healthy order before the poison must be stored")
	}
	if _, ok := store.Get("ORD-NEIGHBOR-AFTER"); !ok {
		t.Fatal("healthy order after the poison must be stored")
	}
	if _, ok := store.Get("ORD-NEIGHBOR-POISON"); ok {
		t.Fatal("poisoned neighbor must not be stored")
	}
	if store.Len() != 2 {
		t.Fatalf("store has %d rows, want exactly the two healthy neighbors", store.Len())
	}
}
