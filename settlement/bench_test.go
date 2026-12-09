package settlement

import (
	"encoding/json"
	"testing"

	jsoniter "github.com/json-iterator/go"
)

var benchValidMessage = canonicalMessage()

var benchBadMessage = buildMessage(
	moveKeyToPosition(canonicalKeys(), "amount_cents", 3),
	map[string]string{"amount_cents": `"NOT-A-NUMBER"`},
)

// BenchmarkRawUnmarshalOrder is the legacy path: package-level
// jsoniter.Unmarshal into a fresh Order.
func BenchmarkRawUnmarshalOrder(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		order := &Order{}
		if err := jsoniter.Unmarshal(benchValidMessage, order); err != nil {
			b.Fatal(err)
		}
		if order.OrderID == "" {
			b.Fatal("empty order")
		}
	}
}

// BenchmarkStdlibUnmarshalOrder gives the encoding/json reference point.
func BenchmarkStdlibUnmarshalOrder(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		order := &Order{}
		if err := json.Unmarshal(benchValidMessage, order); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkGatewayDecodeOnly measures the atomic decode step without
// validation or sink.
func BenchmarkGatewayDecodeOnly(b *testing.B) {
	gateway := NewGateway()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		order, err := gateway.UnmarshalOrder(benchValidMessage)
		if err != nil {
			b.Fatal(err)
		}
		if order.OrderID == "" {
			b.Fatal("empty order")
		}
	}
}

// BenchmarkGatewayIngestDiscard measures the full safe pipeline with a
// sink that does not retain orders.
func BenchmarkGatewayIngestDiscard(b *testing.B) {
	gateway := NewGateway(WithSink(DiscardSink{}))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		outcome := gateway.Ingest(benchValidMessage)
		if !outcome.Accepted {
			b.Fatalf("rejected: %+v", outcome.Rejection)
		}
	}
}

// BenchmarkGatewayIngestStore measures the full pipeline through the
// idempotent in-memory store. The fixed OrderID makes every iteration
// after the first a duplicate, matching upstream re-push traffic.
func BenchmarkGatewayIngestStore(b *testing.B) {
	gateway := NewGateway(WithSink(NewMemoryStore()))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		outcome := gateway.Ingest(benchValidMessage)
		if !outcome.Accepted {
			b.Fatalf("rejected: %+v", outcome.Rejection)
		}
	}
}

// BenchmarkGatewayReject measures the rejected-document path, including
// error classification.
func BenchmarkGatewayReject(b *testing.B) {
	gateway := NewGateway(WithSink(NewMemoryStore()))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		outcome := gateway.Ingest(benchBadMessage)
		if outcome.Rejection == nil || outcome.Rejection.Code != RejectFieldType {
			b.Fatalf("expected field rejection, got %+v", outcome)
		}
	}
}
