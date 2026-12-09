# settlement — atomic ingestion boundary for the settlement gateway

This package turns `github.com/json-iterator/go` into the safe ingestion
boundary required by the settlement gateway. It is a self-contained,
additive component: it does not change the jsoniter core or the decoding
of valid documents.

## The incident, in decoder terms

An upstream batch contained one order with an illegal value in one
column. The gateway rejected the order and returned an error, but the
next reconciliation found a half-populated row: columns before the bad
column (in wire order) were present, columns after it were empty. The
split moved with the position of the bad column in the message; trying
another decoder reversed which side was wiped. Changing databases did
not change the symptom because the defect was never in the database.

The root cause is the streaming struct decoder in the core library:

* It is schema-directed and walks JSON members **in wire order**,
  writing each decoded field directly into the destination struct via
  an unsafe pointer. There is no all-or-nothing commit boundary.
* When a column value is incompatible with its Go type (for example a
  JSON string in `amount_cents`), the low-level number reader records
  an error, returns the zero value and does not consume the offending
  token. The object loop then loses its delimiter position and stops
  walking the remaining members.
* Consequently a fresh target ends up with the **prefix** of columns
  before the collision populated and the **suffix** left at zero. A
  decoder with a different traversal/commit order produces the
  complementary split. The rejection error is real, but the destination
  has already been mutated — any code that persists or shares that
  object around the error stores a torn record.

`TestRawDecoderShowsOrderDependentTornState` in `gateway_test.go`
reproduces this exact law for every position of the bad column.

## The guarantees

1. **One bad column rejects the whole order.** `Gateway.Ingest` decodes
   into a brand-new scratch `Order`, runs validation, and only calls
   the `Sink` after both succeed. A decode or validation failure
   discards the scratch value; the `Sink` is never invoked. No column
   of a rejected document can be stored.
2. **Re-pushes are deterministic.** The pipeline is stateless with
   respect to rejection: identical bytes always yield the same stable
   `RejectError` (code, field, reason) and leave the store untouched.
   `TestIngestRejectsAtomicallyAcrossArrangements` pushes every
   arrangement of the columns plus 64 shuffled permutations and retries
   each bad document three times.
3. **Valid documents decode exactly as before.** The success path uses
   the configured jsoniter API (default `ConfigDefault`, the same API as
   package-level `jsoniter.Unmarshal`) into the same `Order` tags.
   `TestValidMessagesMatchLegacyDecoder` compares every rotation and 128
   shuffled arrangements against both `jsoniter.Unmarshal` and
   `encoding/json` with `reflect.DeepEqual`.
4. **Fast and memory-light.** The safety layer adds one allocation-free
   validation pass and an optional idempotent map write; the decode
   allocation profile is unchanged. See the measured budgets below.

Accepted re-pushes are idempotent by `order_id`: `MemoryStore.Save`
returns `duplicate=true` for an existing key and keeps the first stored
copy. A production `Sink` should upsert inside one database
transaction with `order_id` as the idempotency key.

## Usage

```go
package main

import (
	"log"

	"github.com/json-iterator/go/settlement"
)

func main() {
	store := settlement.NewMemoryStore() // replace with a DB-backed Sink
	gw := settlement.NewGateway(settlement.WithSink(store))

	for _, raw := range batch {
		out := gw.Ingest(raw)
		switch {
		case out.Rejection != nil:
			// Return the stable error to upstream; the order was not stored.
			log.Printf("reject %s field=%s: %v",
				out.Rejection.Code, out.Rejection.Field, out.Rejection)
		case out.Err != nil:
			// Storage failure: retry the same bytes; the Sink is idempotent.
			log.Printf("transient storage error: %v", out.Err)
		default:
			// out.Order is the complete, validated order; out.Duplicate
			// reports an idempotent re-push.
		}
	}
}
```

Customization options:

* `WithAPI(api)` — use `jsoniter.ConfigCompatibleWithStandardLibrary`
  or any frozen `jsoniter.API`.
* `WithValidator(fn)` — replace the default ISO/token/range rules.
* `WithSink(sink)` — plug in a transactional database writer or
  `settlement.SaveFunc`.
* `WithRejectionObserver(fn)` — metrics/audit hook for rejected rows.

`PayloadFingerprint(data)` returns a SHA-256 of the raw bytes for
rejection logs and retry correlation.

## Testing and benchmarks

```sh
go test ./settlement/ -v
go test ./settlement/ -race
go test ./settlement/ -bench=. -benchmem -run='^$'

# Full 500k-order latency/throughput budget (default is 500000):
go test ./settlement/ -run TestBudgetThroughputLatency -v
SETTLEMENT_BUDGET_N=20000 go test ./settlement/ -run TestBudgetThroughputLatency -v
```

Measured on an AMD Ryzen 7 9700X (linux/amd64, Go 1.26), a 500k-order
budget run processed all documents in ~0.33s:

| Metric | Result | Budget |
| --- | --- | --- |
| Throughput | ~1.5M orders/s (implied ~5.4B/hour) | 500k/hour (~139/s) |
| Per-order latency avg / p99 / max | ~0.6µs / ~1.3µs / ~223µs | every order < 7ms |
| Allocated bytes/op (valid) | 448 B for raw and for the gateway path | +10% max |
| Allocations/op (valid) | 21 for raw and for the gateway path | no increase |

Representative benchmarks (`-benchtime=300ms`):

| Benchmark | ns/op | B/op | allocs/op |
| --- | --- | --- | --- |
| `BenchmarkRawUnmarshalOrder` | ~526 | 448 | 21 |
| `BenchmarkGatewayDecodeOnly` | ~529 | 448 | 21 |
| `BenchmarkGatewayIngestDiscard` | ~553 | 448 | 21 |
| `BenchmarkGatewayIngestStore` | ~588 | 448 | 21 |
| `BenchmarkGatewayReject` | ~2184 | 1976 | 30 |

The full safe pipeline is within ~12% of bare decoding even including
the idempotent store write, inside the accepted 20% slowdown; the
decode/validation path itself is within ~5%. Rejection is the slower
path because it formats and classifies the decoder error, but it is
still orders of magnitude below the 7ms ceiling.

## Production checklist

* Implement `Sink.Save` as one atomic transaction per order
  (`INSERT ... ON CONFLICT(order_id) DO NOTHING` or equivalent) so the
  database itself cannot store a partial order.
* Keep the `Order` schema/tags aligned with the upstream wire contract;
  add new columns to the struct before relying on them. Unknown columns
  are ignored by default, matching jsoniter/encoding-json behavior.
* For strict schemas, construct the API with
  `jsoniter.Config{DisallowUnknownFields: true}.Froze()` and pass it
  via `WithAPI`.
* Route `Outcome.Err` (storage failures) to retries; route
  `Outcome.Rejection` to the upstream error response and audit log.
