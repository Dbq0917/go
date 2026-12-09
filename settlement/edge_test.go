package settlement

import "testing"

// TestIngestEmptyAndNullInputs ensures zero-length, whitespace-only and
// JSON null inputs are treated as rejections rather than panics or
// stored empty orders.
func TestIngestEmptyAndNullInputs(t *testing.T) {
	cases := map[string][]byte{
		"empty":      {},
		"whitespace": []byte("   \n\t"),
		"null":       []byte("null"),
	}
	for name, message := range cases {
		t.Run(name, func(t *testing.T) {
			store := NewMemoryStore()
			gateway := NewGateway(WithSink(store))
			outcome := gateway.Ingest(message)
			if outcome.Rejection == nil {
				t.Fatalf("%s: expected rejection, got accepted outcome %+v", name, outcome)
			}
			if outcome.Accepted || outcome.Order != nil {
				t.Fatalf("%s: must not produce an order: %+v", name, outcome)
			}
			if store.Len() != 0 {
				t.Fatalf("%s: nothing may be stored", name)
			}
			again := gateway.Ingest(message)
			if !SameRejection(outcome.Rejection, again.Rejection) {
				t.Fatalf("%s: rejection not deterministic on retry", name)
			}
		})
	}
}

// TestGatewayIsUsableAsLibraryAndDefaultsWork checks the zero-config
// constructor and the option nil-default restoration.
func TestGatewayDefaultsAndNilOptions(t *testing.T) {
	gw := NewGateway(WithValidator(nil), WithSink(nil))
	if gw.validate == nil || gw.sink == nil || gw.api == nil {
		t.Fatal("nil options must restore safe defaults")
	}
	outcome := gw.Ingest(canonicalMessage())
	if !outcome.Accepted {
		t.Fatalf("default gateway should accept canonical message: %+v", outcome.Rejection)
	}
}
