package settlement

import (
	"reflect"

	jsoniter "github.com/json-iterator/go"
)

// Option configures a Gateway.
type Option func(*Gateway)

// Gateway is the safe settlement ingestion boundary. It is safe for
// concurrent use: the jsoniter API, the validator and the Sink are all
// concurrency-safe (MemoryStore guards its map with a RWMutex).
type Gateway struct {
	api              jsoniter.API
	validate         func(*Order) *RejectError
	sink             Sink
	onReject         func(*RejectError)
	jsonNameByGoName map[string]string
}

// NewGateway builds a Gateway with the stock jsoniter default API, the
// default business validator and an in-memory idempotent store.
func NewGateway(options ...Option) *Gateway {
	gateway := &Gateway{
		api:              jsoniter.ConfigDefault,
		validate:         DefaultValidateOrder,
		sink:             NewMemoryStore(),
		jsonNameByGoName: fieldTagIndex(reflect.TypeOf(Order{})),
	}
	for _, option := range options {
		option(gateway)
	}
	if gateway.api == nil {
		gateway.api = jsoniter.ConfigDefault
	}
	if gateway.validate == nil {
		gateway.validate = DefaultValidateOrder
	}
	if gateway.sink == nil {
		gateway.sink = NewMemoryStore()
	}
	if gateway.jsonNameByGoName == nil {
		gateway.jsonNameByGoName = fieldTagIndex(reflect.TypeOf(Order{}))
	}
	return gateway
}

// WithAPI replaces the jsoniter API used for decoding. The default is
// jsoniter.ConfigDefault, the same configuration behind the package
// level jsoniter.Unmarshal, so valid documents decode unchanged.
// Use jsoniter.ConfigCompatibleWithStandardLibrary for stdlib parity.
func WithAPI(api jsoniter.API) Option {
	return func(gateway *Gateway) {
		gateway.api = api
	}
}

// WithValidator replaces the business validation step. Pass nil to
// restore DefaultValidateOrder.
func WithValidator(validate func(*Order) *RejectError) Option {
	return func(gateway *Gateway) {
		gateway.validate = validate
	}
}

// WithSink replaces the persistence boundary. A database-backed Sink
// should commit the order in one transaction.
func WithSink(sink Sink) Option {
	return func(gateway *Gateway) {
		gateway.sink = sink
	}
}

// WithRejectionObserver registers a callback invoked for every
// rejected document. It is intended for metrics and rejection logs;
// the callback must not retain the RejectError beyond the call if the
// caller mutates it (the gateway does not mutate it afterwards).
func WithRejectionObserver(observer func(*RejectError)) Option {
	return func(gateway *Gateway) {
		gateway.onReject = observer
	}
}

// Outcome is the deterministic result of one Ingest call.
type Outcome struct {
	// Accepted is true only when the document decoded, validated and
	// was handed to the Sink successfully.
	Accepted bool

	// Duplicate is true when the Sink already held the same OrderID.
	Duplicate bool

	// Order is the fully decoded order. It is non-nil for accepted
	// outcomes and for storage failures (the document itself was
	// valid); it is nil for rejections.
	Order *Order

	// Rejection is the stable rejection for a bad document. It is nil
	// unless the document was refused.
	Rejection *RejectError

	// Err is a infrastructure failure from the Sink (for example the
	// database is unavailable). The document was valid and may be
	// retried; the idempotent Sink makes the retry safe.
	Err error
}

// UnmarshalOrder decodes one document into a brand new Order using the
// configured jsoniter API. Unlike calling jsoniter.Unmarshal on a
// reused target, the returned order is either complete or nil: a decode
// error never returns a partially populated Order.
func (gateway *Gateway) UnmarshalOrder(data []byte) (*Order, error) {
	order := &Order{}
	if err := gateway.api.Unmarshal(data, order); err != nil {
		return nil, err
	}
	return order, nil
}

// Ingest runs the full safe pipeline for one raw upstream document:
//
//  1. decode into a fresh scratch Order with the unchanged jsoniter
//     path; any decode error becomes a stable RejectError and the
//     scratch is discarded,
//  2. run the business validator; any rule violation rejects the whole
//     order before touching the Sink,
//  3. commit the complete order through the Sink, which is idempotent
//     by OrderID.
//
// Ingest never panics on malformed input and never writes a partial
// order. Repeated calls with the same bytes return the same rejection
// classification and the Sink state is unchanged by rejected calls.
func (gateway *Gateway) Ingest(data []byte) Outcome {
	order := &Order{}
	if err := gateway.api.Unmarshal(data, order); err != nil {
		rejection := classifyDecodeError(err, gateway.jsonNameByGoName)
		gateway.observeRejection(rejection)
		return Outcome{Rejection: rejection}
	}
	if rejection := gateway.validate(order); rejection != nil {
		gateway.observeRejection(rejection)
		return Outcome{Rejection: rejection}
	}
	duplicate, err := gateway.sink.Save(order)
	if err != nil {
		return Outcome{Order: order, Err: err}
	}
	return Outcome{Accepted: true, Duplicate: duplicate, Order: order}
}

func (gateway *Gateway) observeRejection(rejection *RejectError) {
	if gateway.onReject != nil {
		gateway.onReject(rejection)
	}
}
