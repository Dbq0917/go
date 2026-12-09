package settlement

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	jsoniter "github.com/json-iterator/go"
)

type wireField struct {
	wire string
	raw  string
}

// canonicalFields is a valid settlement document in wire order. The
// values satisfy DefaultValidateOrder.
var canonicalFields = []wireField{
	{wire: "order_id", raw: `"ORD202612100001"`},
	{wire: "batch_id", raw: `"BATCH-20261210-07"`},
	{wire: "account_no", raw: `"6222001234567890"`},
	{wire: "amount_cents", raw: `1234567`},
	{wire: "currency", raw: `"CNY"`},
	{wire: "channel", raw: `"UNIONPAY"`},
	{wire: "direction", raw: `"CREDIT"`},
	{wire: "trace_id", raw: `"TRACE-ABC-0001"`},
	{wire: "sign", raw: `"9f86d081884c7d659a2feaa0c55ad015a"`},
	{wire: "remark", raw: `"settlement batch 7"`},
	{wire: "occurred_at", raw: `1796800000`},
}

func canonicalKeys() []string {
	keys := make([]string, 0, len(canonicalFields))
	for _, field := range canonicalFields {
		keys = append(keys, field.wire)
	}
	return keys
}

func canonicalRaw(wire string) string {
	for _, field := range canonicalFields {
		if field.wire == wire {
			return field.raw
		}
	}
	panic("unknown canonical field: " + wire)
}

// buildMessage renders the fields in the requested wire-key order.
// overrides replaces the raw JSON fragment of a key.
func buildMessage(order []string, overrides map[string]string) []byte {
	rawByKey := make(map[string]string, len(canonicalFields)+len(overrides))
	for _, field := range canonicalFields {
		rawByKey[field.wire] = field.raw
	}
	for key, raw := range overrides {
		rawByKey[key] = raw
	}
	var builder strings.Builder
	builder.WriteByte('{')
	for index, key := range order {
		if index > 0 {
			builder.WriteByte(',')
		}
		builder.WriteString(fmt.Sprintf("%q", key))
		builder.WriteByte(':')
		builder.WriteString(rawByKey[key])
	}
	builder.WriteByte('}')
	return []byte(builder.String())
}

func canonicalMessage() []byte {
	return buildMessage(canonicalKeys(), nil)
}

// moveKeyToPosition returns a copy of keys with key placed at position.
func moveKeyToPosition(keys []string, key string, position int) []string {
	rest := make([]string, 0, len(keys)-1)
	for _, candidate := range keys {
		if candidate != key {
			rest = append(rest, candidate)
		}
	}
	result := make([]string, 0, len(keys))
	for index := 0; index < len(keys); index++ {
		if index == position {
			result = append(result, key)
			continue
		}
		restIndex := index
		if index > position {
			restIndex = index - 1
		}
		result = append(result, rest[restIndex])
	}
	return result
}

// shuffledOrders returns deterministic permutations of the keys.
func shuffledOrders(count int, seed int64) [][]string {
	base := canonicalKeys()
	rng := rand.New(rand.NewSource(seed))
	orders := make([][]string, 0, count)
	for i := 0; i < count; i++ {
		order := append([]string(nil), base...)
		rng.Shuffle(len(order), func(a, b int) {
			order[a], order[b] = order[b], order[a]
		})
		orders = append(orders, order)
	}
	return orders
}

func expectedOrder() *Order {
	return &Order{
		OrderID:     "ORD202612100001",
		BatchID:     "BATCH-20261210-07",
		AccountNo:   "6222001234567890",
		AmountCents: 1234567,
		Currency:    "CNY",
		Channel:     "UNIONPAY",
		Direction:   "CREDIT",
		TraceID:     "TRACE-ABC-0001",
		Sign:        "9f86d081884c7d659a2feaa0c55ad015a",
		Remark:      "settlement batch 7",
		OccurredAt:  1796800000,
	}
}

func fieldValueByWire(order *Order, wire string) interface{} {
	switch wire {
	case "order_id":
		return order.OrderID
	case "batch_id":
		return order.BatchID
	case "account_no":
		return order.AccountNo
	case "amount_cents":
		return order.AmountCents
	case "currency":
		return order.Currency
	case "channel":
		return order.Channel
	case "direction":
		return order.Direction
	case "trace_id":
		return order.TraceID
	case "sign":
		return order.Sign
	case "remark":
		return order.Remark
	case "occurred_at":
		return order.OccurredAt
	default:
		panic("unknown wire field: " + wire)
	}
}

func zeroFieldValue(wire string) interface{} {
	switch wire {
	case "amount_cents", "occurred_at":
		return int64(0)
	default:
		return ""
	}
}

// TestRawDecoderShowsOrderDependentTornState locks the root cause found
// during the incident: with the stock streaming decoder, a type error
// at one column terminates the struct walk early. Columns before the
// bad key in wire order are populated; the bad column and every column
// after it stay at their zero value. The split moves with the wire
// position of the bad column.
func TestRawDecoderShowsOrderDependentTornState(t *testing.T) {
	keys := canonicalKeys()
	badKey := "amount_cents"
	badRaw := `"NOT-A-NUMBER"`

	for position := 0; position < len(keys); position++ {
		order := moveKeyToPosition(keys, badKey, position)
		message := buildMessage(order, map[string]string{badKey: badRaw})

		var raw Order
		err := jsoniter.Unmarshal(message, &raw)
		if err == nil {
			t.Fatalf("position %d: expected decode error for %s, got nil", position, message)
		}
		if !strings.Contains(err.Error(), "AmountCents") {
			t.Fatalf("position %d: error should locate AmountCents, got %v", position, err)
		}

		want := expectedOrder()
		for index, key := range order {
			got := fieldValueByWire(&raw, key)
			switch {
			case key == badKey:
				if got != int64(0) {
					t.Fatalf("position %d: bad column %s must be zero, got %#v", position, key, got)
				}
			case index < position:
				wantValue := fieldValueByWire(want, key)
				if !reflect.DeepEqual(got, wantValue) {
					t.Fatalf("position %d: prefix column %s must survive (%#v), got %#v",
						position, key, wantValue, got)
				}
			default:
				wantZero := zeroFieldValue(key)
				if !reflect.DeepEqual(got, wantZero) {
					t.Fatalf("position %d: suffix column %s must be empty after abort, got %#v",
						position, key, got)
				}
			}
		}
	}
}

// TestIngestRejectsAtomicallyAcrossArrangements is the main acceptance
// matrix: every arrangement of the document, with the bad column at any
// position and in many shuffled orders, must be rejected as a whole,
// store nothing, and produce the same rejection on repeated pushes.
func TestIngestRejectsAtomicallyAcrossArrangements(t *testing.T) {
	keys := canonicalKeys()
	badKey := "amount_cents"
	badRaw := `"NOT-A-NUMBER"`

	arrangements := make([][]string, 0, len(keys)+64)
	for position := 0; position < len(keys); position++ {
		arrangements = append(arrangements, moveKeyToPosition(keys, badKey, position))
	}
	for _, shuffled := range shuffledOrders(64, 20261210) {
		// Force the bad column into the shuffled stream as well.
		arrangements = append(arrangements, shuffled)
	}

	for caseIndex, order := range arrangements {
		message := buildMessage(order, map[string]string{badKey: badRaw})
		fingerprint := PayloadFingerprint(message)
		store := NewMemoryStore()
		gateway := NewGateway(WithSink(store))

		first := gateway.Ingest(message)
		if first.Accepted {
			t.Fatalf("case %d: bad document must not be accepted: %s", caseIndex, message)
		}
		if first.Order != nil {
			t.Fatalf("case %d: rejection must not return a partial Order", caseIndex)
		}
		if first.Err != nil {
			t.Fatalf("case %d: unexpected infrastructure error: %v", caseIndex, first.Err)
		}
		if first.Rejection == nil {
			t.Fatalf("case %d: missing rejection", caseIndex)
		}
		if first.Rejection.Code != RejectFieldType {
			t.Fatalf("case %d: code=%s want %s (err=%s)",
				caseIndex, first.Rejection.Code, RejectFieldType, first.Rejection.Error())
		}
		if first.Rejection.Field != "amount_cents" {
			t.Fatalf("case %d: field=%q want amount_cents (reason=%s)",
				caseIndex, first.Rejection.Field, first.Rejection.Reason)
		}
		if store.Len() != 0 {
			t.Fatalf("case %d: rejected order leaked %d row(s) into store", caseIndex, store.Len())
		}
		if PayloadFingerprint(message) != fingerprint {
			t.Fatalf("case %d: fingerprint must be deterministic", caseIndex)
		}

		for retry := 0; retry < 3; retry++ {
			repeated := gateway.Ingest(message)
			if repeated.Accepted || repeated.Rejection == nil {
				t.Fatalf("case %d retry %d: repeated push must still be rejected", caseIndex, retry)
			}
			if !SameRejection(first.Rejection, repeated.Rejection) {
				t.Fatalf("case %d retry %d: rejection changed: first=%v repeat=%v",
					caseIndex, retry, first.Rejection, repeated.Rejection)
			}
			if first.Rejection.Error() != repeated.Rejection.Error() {
				t.Fatalf("case %d retry %d: rejection text not deterministic:\nfirst=%s\nagain=%s",
					caseIndex, retry, first.Rejection.Error(), repeated.Rejection.Error())
			}
			if store.Len() != 0 {
				t.Fatalf("case %d retry %d: store must stay empty", caseIndex, retry)
			}
		}
	}
}

// TestIngestValidationRejections covers documents that decode fine but
// violate the gateway rules: again the whole order is refused and the
// store stays empty on every retry.
func TestIngestValidationRejections(t *testing.T) {
	longRemark := `"` + strings.Repeat("x", MaxRemarkLength+1) + `"`
	cases := []struct {
		name     string
		override map[string]string
		field    string
	}{
		{name: "empty order_id", override: map[string]string{"order_id": `""`}, field: "order_id"},
		{name: "bad order_id token", override: map[string]string{"order_id": `"ORD 1001!"`}, field: "order_id"},
		{name: "empty batch_id", override: map[string]string{"batch_id": `""`}, field: "batch_id"},
		{name: "empty account", override: map[string]string{"account_no": `""`}, field: "account_no"},
		{name: "zero amount", override: map[string]string{"amount_cents": `0`}, field: "amount_cents"},
		{name: "negative amount", override: map[string]string{"amount_cents": `-5`}, field: "amount_cents"},
		{name: "amount overflow", override: map[string]string{"amount_cents": `99999999999999999999`}, field: "amount_cents"},
		{name: "unknown currency", override: map[string]string{"currency": `"XXX"`}, field: "currency"},
		{name: "unknown channel", override: map[string]string{"channel": `"TELEGRAM"`}, field: "channel"},
		{name: "bad direction", override: map[string]string{"direction": `"SIDEWAYS"`}, field: "direction"},
		{name: "empty trace", override: map[string]string{"trace_id": `""`}, field: "trace_id"},
		{name: "empty sign", override: map[string]string{"sign": `""`}, field: "sign"},
		{name: "remark too long", override: map[string]string{"remark": longRemark}, field: "remark"},
		{name: "zero occurred_at", override: map[string]string{"occurred_at": `0`}, field: "occurred_at"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			message := buildMessage(canonicalKeys(), tc.override)
			store := NewMemoryStore()
			gateway := NewGateway(WithSink(store))

			first := gateway.Ingest(message)
			if first.Rejection == nil {
				t.Fatalf("expected rejection, got accepted outcome: %+v", first)
			}
			wantCode := RejectValidation
			if tc.name == "amount overflow" {
				wantCode = RejectFieldType
			}
			if first.Rejection.Code != wantCode {
				t.Fatalf("code=%s want %s: %s", first.Rejection.Code, wantCode, first.Rejection.Error())
			}
			if first.Rejection.Field != tc.field {
				t.Fatalf("field=%q want %q", first.Rejection.Field, tc.field)
			}
			if store.Len() != 0 {
				t.Fatalf("rejected order leaked into store: %d rows", store.Len())
			}
			for retry := 0; retry < 2; retry++ {
				repeated := gateway.Ingest(message)
				if !SameRejection(first.Rejection, repeated.Rejection) {
					t.Fatalf("retry %d changed rejection", retry)
				}
				if store.Len() != 0 {
					t.Fatalf("store must stay empty on retry")
				}
			}
		})
	}
}

// TestIngestMalformedJSON ensures syntax-level garbage is rejected
// without panicking and never reaches the store.
func TestIngestMalformedJSON(t *testing.T) {
	cases := map[string][]byte{
		"truncated object":   []byte(`{"order_id":"ORD1"`),
		"missing value":      []byte(`{"order_id":}`),
		"plain garbage":      []byte(`not json at all`),
		"top level number":   []byte(`12345`),
		"unclosed string":    []byte(`{"order_id":"abc`),
		"trailing comma":     []byte(`{"order_id":"ORD1",}`),
		"trailing documents": []byte(`{"order_id":"ORD1"} {"x":1}`),
	}
	for name, message := range cases {
		t.Run(name, func(t *testing.T) {
			store := NewMemoryStore()
			gateway := NewGateway(WithSink(store))
			outcome := gateway.Ingest(message)
			if outcome.Rejection == nil {
				t.Fatalf("expected rejection for %s, got %+v", name, outcome)
			}
			if outcome.Accepted || outcome.Order != nil {
				t.Fatalf("malformed input must not produce an order: %+v", outcome)
			}
			if store.Len() != 0 {
				t.Fatalf("malformed input leaked into store")
			}
			again := gateway.Ingest(message)
			if !SameRejection(outcome.Rejection, again.Rejection) {
				t.Fatalf("malformed rejection not deterministic on retry")
			}
		})
	}
}

// TestValidMessagesMatchLegacyDecoder proves requirement three: every
// conforming document, regardless of key arrangement or value encoding,
// decodes to exactly the same Order as the old jsoniter.Unmarshal path
// and as encoding/json.
func TestValidMessagesMatchLegacyDecoder(t *testing.T) {
	orders := [][]string{canonicalKeys()}
	for shift := 1; shift < len(canonicalKeys()); shift++ {
		keys := canonicalKeys()
		rotated := append(keys[shift:], keys[:shift]...)
		orders = append(orders, rotated)
	}
	orders = append(orders, shuffledOrders(128, 987654321)...)

	gateway := NewGateway()
	for caseIndex, order := range orders {
		message := buildMessage(order, nil)

		var legacy Order
		if err := jsoniter.Unmarshal(message, &legacy); err != nil {
			t.Fatalf("case %d: legacy jsoniter decode failed: %v\nmsg=%s", caseIndex, err, message)
		}
		var std Order
		if err := json.Unmarshal(message, &std); err != nil {
			t.Fatalf("case %d: stdlib decode failed: %v\nmsg=%s", caseIndex, err, message)
		}
		outcome := gateway.Ingest(message)
		if outcome.Rejection != nil {
			t.Fatalf("case %d: valid message rejected: %s\nmsg=%s",
				caseIndex, outcome.Rejection.Error(), message)
		}
		if outcome.Err != nil {
			t.Fatalf("case %d: sink error: %v", caseIndex, outcome.Err)
		}
		if !outcome.Accepted {
			t.Fatalf("case %d: valid message not accepted", caseIndex)
		}
		if !reflect.DeepEqual(outcome.Order, &legacy) {
			t.Fatalf("case %d: gateway order differs from legacy jsoniter\nwant=%#v\ngot =%#v",
				caseIndex, legacy, *outcome.Order)
		}
		if !reflect.DeepEqual(outcome.Order, &std) {
			t.Fatalf("case %d: gateway order differs from encoding/json\nwant=%#v\ngot =%#v",
				caseIndex, std, *outcome.Order)
		}
	}
}

// TestValidMessageVariants covers encoding and edge values that must
// survive unchanged.
func TestValidMessageVariants(t *testing.T) {
	variants := []map[string]string{
		{"remark": `"结算批次 ⑦｜全量"`},
		{"remark": `"line1\nline2\ttab\"quote\\slash"`},
		{"remark": `"<a>&\"x\"</a>"`},
		{"amount_cents": `99999999999999`},
		{"amount_cents": `1`},
		{"remark": `null`},
		{"trace_id": `"TRACE-2026-12-10-中文-0007"`},
	}
	extraField := `,"upstream_extra":"kept-but-ignored"`

	gateway := NewGateway()
	for index, overrides := range variants {
		message := buildMessage(canonicalKeys(), overrides)
		if index == len(variants)-1 {
			message = append(message[:len(message)-1], append([]byte(extraField), '}')...)
		}

		var legacy Order
		if err := jsoniter.Unmarshal(message, &legacy); err != nil {
			t.Fatalf("variant %d: legacy decode failed: %v\nmsg=%s", index, err, message)
		}
		outcome := gateway.Ingest(message)
		if outcome.Rejection != nil {
			t.Fatalf("variant %d rejected: %s\nmsg=%s", index, outcome.Rejection.Error(), message)
		}
		if !reflect.DeepEqual(outcome.Order, &legacy) {
			t.Fatalf("variant %d mismatch\nwant=%#v\ngot=%#v", index, legacy, *outcome.Order)
		}
	}
}

// TestGatewayWithStandardLibraryConfig proves the atomic boundary works
// with the compatibility-oriented jsoniter configuration as well.
func TestGatewayWithStandardLibraryConfig(t *testing.T) {
	gateway := NewGateway(WithAPI(jsoniter.ConfigCompatibleWithStandardLibrary))
	for position := 0; position < len(canonicalKeys()); position++ {
		order := moveKeyToPosition(canonicalKeys(), "amount_cents", position)
		bad := buildMessage(order, map[string]string{"amount_cents": `"BAD"`})
		outcome := gateway.Ingest(bad)
		if outcome.Rejection == nil || outcome.Rejection.Code != RejectFieldType {
			t.Fatalf("position %d: expected field rejection, got %+v", position, outcome)
		}

		good := buildMessage(order, nil)
		var std Order
		if err := json.Unmarshal(good, &std); err != nil {
			t.Fatalf("stdlib decode: %v", err)
		}
		accepted := gateway.Ingest(good)
		if accepted.Rejection != nil || !accepted.Accepted {
			t.Fatalf("position %d: valid arrangement rejected: %+v", position, accepted)
		}
		if !reflect.DeepEqual(accepted.Order, &std) {
			t.Fatalf("position %d: mismatch with stdlib", position)
		}
	}
}

// TestAcceptedRepushIsIdempotent models upstream re-pushing a valid
// order: the row is stored once and every later push reports duplicate.
func TestAcceptedRepushIsIdempotent(t *testing.T) {
	store := NewMemoryStore()
	gateway := NewGateway(WithSink(store))
	message := canonicalMessage()

	for push := 0; push < 5; push++ {
		outcome := gateway.Ingest(message)
		if outcome.Rejection != nil || outcome.Err != nil {
			t.Fatalf("push %d failed: %+v", push, outcome)
		}
		if push == 0 {
			if !outcome.Accepted || outcome.Duplicate {
				t.Fatalf("first push must be accepted and not duplicate: %+v", outcome)
			}
		} else if !outcome.Accepted || !outcome.Duplicate {
			t.Fatalf("push %d must be accepted duplicate: %+v", push, outcome)
		}
	}
	if store.Len() != 1 {
		t.Fatalf("store must hold exactly one row, got %d", store.Len())
	}
	stored, ok := store.Get(expectedOrder().OrderID)
	if !ok {
		t.Fatalf("order not found in store")
	}
	if !reflect.DeepEqual(stored, expectedOrder()) {
		t.Fatalf("stored order mismatch\nwant=%#v\ngot=%#v", expectedOrder(), stored)
	}
}

// TestSinkErrorIsRetryable ensures a storage failure is surfaced as a
// retryable infrastructure error rather than a rejection, and the
// valid decoded order is available for the retry.
func TestSinkErrorIsRetryable(t *testing.T) {
	var attempts int32
	failing := SaveFunc(func(*Order) (bool, error) {
		atomic.AddInt32(&attempts, 1)
		if atomic.LoadInt32(&attempts) == 1 {
			return false, errors.New("database connection lost")
		}
		return false, nil
	})
	gateway := NewGateway(WithSink(failing))

	first := gateway.Ingest(canonicalMessage())
	if first.Accepted || first.Rejection != nil || first.Err == nil {
		t.Fatalf("expected sink error outcome, got %+v", first)
	}
	if first.Order == nil || first.Order.OrderID != expectedOrder().OrderID {
		t.Fatalf("valid order should be returned for retry, got %+v", first.Order)
	}

	second := gateway.Ingest(canonicalMessage())
	if !second.Accepted || second.Err != nil {
		t.Fatalf("retry after sink recovery should succeed: %+v", second)
	}
}

// TestConcurrentIngest exercises the gateway from many goroutines with a
// mix of valid and bad documents; it is mainly run under -race.
func TestConcurrentIngest(t *testing.T) {
	store := NewMemoryStore()
	var rejections int64
	gateway := NewGateway(
		WithSink(store),
		WithRejectionObserver(func(*RejectError) { atomic.AddInt64(&rejections, 1) }),
	)

	const goroutines = 32
	const perGoroutine = 200
	var wg sync.WaitGroup
	for goroutine := 0; goroutine < goroutines; goroutine++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iteration := 0; iteration < perGoroutine; iteration++ {
				if iteration%2 == 0 {
					outcome := gateway.Ingest(canonicalMessage())
					if !outcome.Accepted || outcome.Rejection != nil {
						t.Errorf("worker %d iteration %d: valid ingest failed: %+v",
							worker, iteration, outcome)
					}
				} else {
					position := iteration % len(canonicalKeys())
					order := moveKeyToPosition(canonicalKeys(), "amount_cents", position)
					bad := buildMessage(order, map[string]string{"amount_cents": `"BAD"`})
					outcome := gateway.Ingest(bad)
					if outcome.Rejection == nil || outcome.Rejection.Code != RejectFieldType {
						t.Errorf("worker %d iteration %d: expected field rejection: %+v",
							worker, iteration, outcome)
					}
				}
			}
		}(goroutine)
	}
	wg.Wait()

	if store.Len() != 1 {
		t.Fatalf("concurrent valid pushes must converge to one row, got %d", store.Len())
	}
	wantRejections := int64(goroutines * perGoroutine / 2)
	if atomic.LoadInt64(&rejections) != wantRejections {
		t.Fatalf("observed %d rejections, want %d", rejections, wantRejections)
	}
}

func TestMemoryStoreSemantics(t *testing.T) {
	store := NewMemoryStore()
	order := expectedOrder()

	duplicate, err := store.Save(order)
	if err != nil || duplicate {
		t.Fatalf("first save: duplicate=%v err=%v", duplicate, err)
	}
	duplicate, err = store.Save(order)
	if err != nil || !duplicate {
		t.Fatalf("second save: duplicate=%v err=%v", duplicate, err)
	}
	if store.Len() != 1 {
		t.Fatalf("Len=%d want 1", store.Len())
	}
	if got, ok := store.Get(order.OrderID); !ok || got != order {
		t.Fatalf("Get returned %v ok=%v", got, ok)
	}
	if _, err := store.Save(&Order{}); !errors.Is(err, ErrEmptyOrderID) {
		t.Fatalf("empty order id error = %v, want ErrEmptyOrderID", err)
	}
	if ids := store.IDs(); len(ids) != 1 || ids[0] != order.OrderID {
		t.Fatalf("IDs = %v", ids)
	}
	if snapshot := store.Snapshot(); len(snapshot) != 1 || snapshot[0] != order {
		t.Fatalf("Snapshot = %v", snapshot)
	}
}

func TestRejectionClassificationAndSentinels(t *testing.T) {
	message := buildMessage(moveKeyToPosition(canonicalKeys(), "amount_cents", 2),
		map[string]string{"amount_cents": `"BAD"`})
	gateway := NewGateway()
	outcome := gateway.Ingest(message)
	if outcome.Rejection == nil {
		t.Fatal("expected rejection")
	}
	if !errors.Is(outcome.Rejection, ErrFieldType) {
		t.Fatal("errors.Is must map to ErrFieldType")
	}
	if errors.Is(outcome.Rejection, ErrValidation) {
		t.Fatal("field type rejection must not match ErrValidation")
	}
	validation := NewValidationError("currency", "nope")
	if !errors.Is(validation, ErrValidation) {
		t.Fatal("validation rejection must match ErrValidation")
	}

	fingerprint := PayloadFingerprint(message)
	if len(fingerprint) != 64 {
		t.Fatalf("fingerprint length = %d, want 64", len(fingerprint))
	}
	if PayloadFingerprint(message) != fingerprint {
		t.Fatal("fingerprint not deterministic")
	}
	if PayloadFingerprint(append(append([]byte(nil), message...), 'x')) == fingerprint {
		t.Fatal("different payloads must have different fingerprints")
	}
}
