package settlement

import (
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"testing"
	"time"

	jsoniter "github.com/json-iterator/go"
)

const (
	// requiredHourlyThroughput is the gateway SLA from the incident
	// brief: 500,000 orders per hour (~139 orders/s).
	requiredHourlyThroughput = 500000
	// maxPerOrderLatency is the per-message latency ceiling.
	maxPerOrderLatency = 7 * time.Millisecond
	// budgetCorpusSize keeps the working set bounded while still
	// rotating OrderIDs so the store exercises inserts and lookups.
	budgetCorpusSize = 1024
)

func budgetN(t *testing.T) int {
	t.Helper()
	n := 500000
	if raw := os.Getenv("SETTLEMENT_BUDGET_N"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			t.Fatalf("invalid SETTLEMENT_BUDGET_N=%q: %v", raw, err)
		}
		n = parsed
	}
	return n
}

func buildBudgetCorpus(size int) [][]byte {
	corpus := make([][]byte, 0, size)
	for i := 0; i < size; i++ {
		overrides := map[string]string{
			"order_id":   fmt.Sprintf(`"ORD-BUDGET-%06d"`, i),
			"batch_id":   `"BATCH-BUDGET"`,
			"trace_id":   fmt.Sprintf(`"TRACE-BUDGET-%06d"`, i),
			"account_no": `"6222000000000000"`,
		}
		corpus = append(corpus, buildMessage(canonicalKeys(), overrides))
	}
	return corpus
}

// TestBudgetThroughputLatency processes the full 500k-order budget
// (override with SETTLEMENT_BUDGET_N for quick runs) and checks the
// per-order 7ms ceiling and the hourly throughput target.
func TestBudgetThroughputLatency(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping throughput budget in -short mode")
	}
	n := budgetN(t)
	corpus := buildBudgetCorpus(budgetCorpusSize)
	store := NewMemoryStore()
	gateway := NewGateway(WithSink(store))

	// Warm up decoder construction, iterator/stream pools and the
	// store map so the measured window reflects steady state.
	for i := 0; i < 2000; i++ {
		if out := gateway.Ingest(corpus[i%len(corpus)]); !out.Accepted {
			t.Fatalf("warmup failure: %+v", out.Rejection)
		}
	}
	runtime.GC()

	latencies := make([]time.Duration, 0, n)
	var sum time.Duration
	start := time.Now()
	for i := 0; i < n; i++ {
		message := corpus[i%len(corpus)]
		opStart := time.Now()
		outcome := gateway.Ingest(message)
		elapsed := time.Since(opStart)
		if outcome.Rejection != nil || outcome.Err != nil || !outcome.Accepted {
			t.Fatalf("budget iteration %d failed: rejection=%v err=%v",
				i, outcome.Rejection, outcome.Err)
		}
		latencies = append(latencies, elapsed)
		sum += elapsed
	}
	total := time.Since(start)

	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	percentile := func(ratio float64) time.Duration {
		index := int(float64(len(sorted)-1) * ratio)
		return sorted[index]
	}
	maxLatency := sorted[len(sorted)-1]
	p50 := percentile(0.50)
	p99 := percentile(0.99)
	p999 := percentile(0.999)
	avg := sum / time.Duration(n)
	perSecond := float64(n) / total.Seconds()
	hourly := perSecond * 3600

	t.Logf("budget n=%d total=%s throughput=%.0f/s (implied %.0f orders/hour, target %d/hour)",
		n, total, perSecond, hourly, requiredHourlyThroughput)
	t.Logf("latency avg=%s p50=%s p99=%s p999=%s max=%s (ceiling %s)",
		avg, p50, p99, p999, maxLatency, maxPerOrderLatency)
	t.Logf("store rows=%d (bounded corpus rotation)", store.Len())

	if maxLatency > maxPerOrderLatency {
		t.Fatalf("worst per-order latency %s exceeds %s", maxLatency, maxPerOrderLatency)
	}
	if avg > maxPerOrderLatency {
		t.Fatalf("average per-order latency %s exceeds %s", avg, maxPerOrderLatency)
	}
	if hourly < float64(requiredHourlyThroughput) {
		t.Fatalf("implied throughput %.0f/hour is below target %d/hour",
			hourly, requiredHourlyThroughput)
	}
}

// measureAllocatedBytesPerOp reports cumulative heap bytes allocated per
// operation between two MemStats readings. TotalAlloc is monotonic and
// counts allocations even after GC.
func measureAllocatedBytesPerOp(t *testing.T, operations int, run func()) float64 {
	t.Helper()
	for i := 0; i < 500; i++ {
		run()
	}
	runtime.GC()

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < operations; i++ {
		run()
	}
	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	return float64(allocated) / float64(operations)
}

// TestBudgetAllocationOverhead checks that the atomic gateway path does
// not increase per-message heap allocation pressure by more than the
// allowed ten percent versus the legacy jsoniter.Unmarshal path.
func TestBudgetAllocationOverhead(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping allocation budget in -short mode")
	}
	message := canonicalMessage()
	const operations = 50000

	var rawKeep *Order
	rawBytes := measureAllocatedBytesPerOp(t, operations, func() {
		order := &Order{}
		if err := jsoniter.Unmarshal(message, order); err != nil {
			t.Fatalf("raw unmarshal: %v", err)
		}
		rawKeep = order
	})
	runtime.KeepAlive(rawKeep)

	discardGateway := NewGateway(WithSink(DiscardSink{}))
	var safeKeep *Order
	safeBytes := measureAllocatedBytesPerOp(t, operations, func() {
		outcome := discardGateway.Ingest(message)
		if outcome.Rejection != nil {
			t.Fatalf("gateway ingest: %s", outcome.Rejection.Error())
		}
		safeKeep = outcome.Order
	})
	runtime.KeepAlive(safeKeep)

	t.Logf("allocated bytes/op raw=%.1f atomic-gateway=%.1f overhead=%.2f%%",
		rawBytes, safeBytes, (safeBytes-rawBytes)/rawBytes*100)

	if safeBytes > rawBytes*1.10 {
		t.Fatalf("gateway allocation overhead %.1f bytes/op exceeds 10%% budget (raw %.1f)",
			safeBytes, rawBytes)
	}
}
