package settlement

import (
	"errors"
	"sort"
	"sync"
)

// ErrEmptyOrderID is returned by stores when an order has no primary key.
// The default validator already rejects this, but stores defend the
// persistence boundary independently.
var ErrEmptyOrderID = errors.New("settlement: order_id is empty")

// Sink is the persistence boundary of the gateway. A production
// implementation writes the order to the settlement database inside a
// transaction; the gateway only calls Save after the whole document
// has decoded and validated successfully, so a rejected order can
// never reach a Sink.
//
// Save must be safe for concurrent use. It returns duplicate=true when
// the same OrderID was already stored, which makes upstream re-pushes
// of an accepted order idempotent.
type Sink interface {
	Save(order *Order) (duplicate bool, err error)
}

// SaveFunc adapts a function to the Sink interface.
type SaveFunc func(order *Order) (duplicate bool, err error)

// Save implements Sink.
func (save SaveFunc) Save(order *Order) (bool, error) {
	return save(order)
}

// DiscardSink accepts every order and drops it. It is useful for
// decode/validation benchmarks and for gateways whose persistence is
// wired elsewhere.
type DiscardSink struct{}

// Save implements Sink.
func (DiscardSink) Save(*Order) (bool, error) { return false, nil }

// MemoryStore is a concurrency-safe in-memory Sink keyed by OrderID.
// It is the reference persistence used by tests and examples; the same
// atomic-ingest contract applies to a database-backed Sink.
type MemoryStore struct {
	mu     sync.RWMutex
	orders map[string]*Order
}

// NewMemoryStore creates an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{orders: make(map[string]*Order)}
}

// Save stores the order on first sight and reports duplicate on
// re-push of an existing OrderID. The first stored copy is retained.
func (store *MemoryStore) Save(order *Order) (bool, error) {
	if order == nil || order.OrderID == "" {
		return false, ErrEmptyOrderID
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if _, exists := store.orders[order.OrderID]; exists {
		return true, nil
	}
	store.orders[order.OrderID] = order
	return false, nil
}

// Get returns the stored order for id.
func (store *MemoryStore) Get(orderID string) (*Order, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	order, ok := store.orders[orderID]
	return order, ok
}

// Len returns the number of distinct stored orders.
func (store *MemoryStore) Len() int {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return len(store.orders)
}

// IDs returns all stored OrderIDs in sorted order, for deterministic
// assertions and reconciliation reports.
func (store *MemoryStore) IDs() []string {
	store.mu.RLock()
	defer store.mu.RUnlock()
	ids := make([]string, 0, len(store.orders))
	for id := range store.orders {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// Snapshot returns a copy of the stored orders in OrderID order.
func (store *MemoryStore) Snapshot() []*Order {
	store.mu.RLock()
	defer store.mu.RUnlock()
	ids := make([]string, 0, len(store.orders))
	for id := range store.orders {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	orders := make([]*Order, 0, len(ids))
	for _, id := range ids {
		orders = append(orders, store.orders[id])
	}
	return orders
}
