package settlement_test

import (
	"fmt"

	"github.com/json-iterator/go/settlement"
)

func ExampleGateway_Ingest() {
	store := settlement.NewMemoryStore()
	gateway := settlement.NewGateway(settlement.WithSink(store))

	good := []byte(`{
		"order_id": "ORD-EXAMPLE-1",
		"batch_id": "BATCH-EXAMPLE",
		"account_no": "6222001234567890",
		"amount_cents": 1234567,
		"currency": "CNY",
		"channel": "UNIONPAY",
		"direction": "CREDIT",
		"trace_id": "TRACE-EXAMPLE-1",
		"sign": "9f86d081884c7d659a2feaa0c55ad015a",
		"remark": "settlement example",
		"occurred_at": 1796800000
	}`)
	accepted := gateway.Ingest(good)
	fmt.Printf("accepted=%v order=%s duplicate=%v\n",
		accepted.Accepted, accepted.Order.OrderID, accepted.Duplicate)

	// This document has a string in the integer amount_cents column and
	// the bad column sits in the middle of the wire order.
	bad := []byte(`{
		"order_id": "ORD-EXAMPLE-2",
		"batch_id": "BATCH-EXAMPLE",
		"account_no": "6222001234567890",
		"amount_cents": "NOT-A-NUMBER",
		"currency": "CNY",
		"channel": "UNIONPAY",
		"direction": "CREDIT",
		"trace_id": "TRACE-EXAMPLE-2",
		"sign": "9f86d081884c7d659a2feaa0c55ad015a",
		"remark": "bad row",
		"occurred_at": 1796800000
	}`)
	first := gateway.Ingest(bad)
	fmt.Printf("rejected code=%s field=%s storeRows=%d\n",
		first.Rejection.Code, first.Rejection.Field, store.Len())

	// Upstream re-pushes the same rejected document: the outcome is
	// identical and no row is ever stored.
	retry := gateway.Ingest(bad)
	fmt.Printf("retrySame=%v code=%s storeRows=%d\n",
		settlement.SameRejection(first.Rejection, retry.Rejection),
		retry.Rejection.Code, store.Len())

	// Output:
	// accepted=true order=ORD-EXAMPLE-1 duplicate=false
	// rejected code=FIELD_TYPE field=amount_cents storeRows=1
	// retrySame=true code=FIELD_TYPE storeRows=1
}
