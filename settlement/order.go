// Package settlement provides the atomic ingestion boundary for the
// settlement gateway.
//
// Upstream pushes batches of settlement orders as JSON documents. The
// gateway rule is strict: if any column of an order is invalid, the
// whole order is rejected and zero columns may reach the persistence
// layer. A rejected document pushed again must produce the same
// rejection every time, while documents that match the wire contract
// must decode exactly as they did with the plain jsoniter Unmarshal
// path.
//
// The package builds on github.com/json-iterator/go and deliberately
// keeps the decoding step identical to the legacy path: every document
// is decoded into a brand new Order, and the decoded value is published
// through a Sink only after decoding and validation both succeed. A
// failed decode or validation discards the scratch Order, so the
// order-dependent partial-write behavior of the streaming decoder can
// never become a half-stored record.
package settlement

import "strconv"

// Order is one settlement order ("dan-zi") carried by an upstream
// batch. The json tags are the wire contract agreed with upstream.
type Order struct {
	OrderID     string `json:"order_id"`
	BatchID     string `json:"batch_id"`
	AccountNo   string `json:"account_no"`
	AmountCents int64  `json:"amount_cents"`
	Currency    string `json:"currency"`
	Channel     string `json:"channel"`
	Direction   string `json:"direction"`
	TraceID     string `json:"trace_id"`
	Sign        string `json:"sign"`
	Remark      string `json:"remark"`
	OccurredAt  int64  `json:"occurred_at"`
}

// Bounds enforced by DefaultValidateOrder. They are deliberately loose
// for real settlement traffic but keep a malformed column from being
// accepted as a plausible order.
const (
	MaxOrderIDLength   = 64
	MaxBatchIDLength   = 64
	MaxAccountNoLength = 32
	MaxTraceIDLength   = 128
	MaxSignLength      = 128
	MaxRemarkLength    = 512

	// MaxAmountCents is 10^14 cents, i.e. 10^12 major currency units.
	MaxAmountCents int64 = 100000000000000
)

var supportedCurrencies = map[string]bool{
	"CNY": true,
	"USD": true,
	"HKD": true,
	"EUR": true,
	"JPY": true,
	"GBP": true,
	"SGD": true,
}

var supportedChannels = map[string]bool{
	"SWIFT":    true,
	"ACH":      true,
	"SEPA":     true,
	"ALIPAY":   true,
	"WECHAT":   true,
	"UNIONPAY": true,
	"INTERNAL": true,
}

var supportedDirections = map[string]bool{
	"DEBIT":  true,
	"CREDIT": true,
}

// DefaultValidateOrder applies the gateway business rules to a fully
// decoded order. It is allocation-free on the success path and returns
// the first violated rule as a *RejectError.
func DefaultValidateOrder(order *Order) *RejectError {
	if order == nil {
		return NewValidationError("order", "order is nil")
	}
	if !isToken(order.OrderID) || len(order.OrderID) > MaxOrderIDLength {
		return NewValidationError("order_id",
			"order_id must be 1.."+strconv.Itoa(MaxOrderIDLength)+" chars of [A-Za-z0-9_-]")
	}
	if order.BatchID == "" || len(order.BatchID) > MaxBatchIDLength {
		return NewValidationError("batch_id",
			"batch_id must be 1.."+strconv.Itoa(MaxBatchIDLength)+" chars")
	}
	if order.AccountNo == "" || len(order.AccountNo) > MaxAccountNoLength {
		return NewValidationError("account_no",
			"account_no must be 1.."+strconv.Itoa(MaxAccountNoLength)+" chars")
	}
	if order.AmountCents <= 0 {
		return NewValidationError("amount_cents", "amount_cents must be a positive integer")
	}
	if order.AmountCents > MaxAmountCents {
		return NewValidationError("amount_cents", "amount_cents exceeds the supported range")
	}
	if !supportedCurrencies[order.Currency] {
		return NewValidationError("currency", "currency is not a supported ISO 4217 code")
	}
	if !supportedChannels[order.Channel] {
		return NewValidationError("channel", "channel is not supported")
	}
	if !supportedDirections[order.Direction] {
		return NewValidationError("direction", "direction must be DEBIT or CREDIT")
	}
	if order.TraceID == "" || len(order.TraceID) > MaxTraceIDLength {
		return NewValidationError("trace_id",
			"trace_id must be 1.."+strconv.Itoa(MaxTraceIDLength)+" chars")
	}
	if order.Sign == "" || len(order.Sign) > MaxSignLength {
		return NewValidationError("sign",
			"sign must be 1.."+strconv.Itoa(MaxSignLength)+" chars")
	}
	if len(order.Remark) > MaxRemarkLength {
		return NewValidationError("remark",
			"remark must be at most "+strconv.Itoa(MaxRemarkLength)+" chars")
	}
	if order.OccurredAt <= 0 {
		return NewValidationError("occurred_at", "occurred_at must be a positive unix timestamp")
	}
	return nil
}

func isToken(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '_' || r == '-':
		default:
			return false
		}
	}
	return true
}
