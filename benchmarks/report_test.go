//go:build benchmark

package benchmarks

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

type runResult struct {
	broker       string
	size, buffer int
	run          int
	warmup       bool

	pubDur     time.Duration
	settleDur  time.Duration
	pubRate    float64
	settleRate float64

	calls        int64
	keysDelta    int64
	rowsDelta    int64
	marksOKDelta int64
	marksMillis  float64
	pgXactDelta  int64

	redisCmds map[string]int64

	varzInMsgsDelta int64   // NATS server received-messages delta; -1 for Redis
	brokerCPU       float64 // broker process CPU seconds (Redis INFO); -1 n/a
	brokerMemPeak   int64   // peak broker memory bytes (INFO or /varz); -1 n/a

	runnerCPU   float64 // runner process CPU seconds during the run; -1 n/a
	runnerAlloc uint64
	heapEnd     uint64

	samplesSettled int
	pendingFinal   int64
	notes          string
}

type scenarioResult struct {
	broker        string
	size, buffer  int
	runs          []runResult
	medPubRate    float64
	medSettleRate float64
	medSettleDur  time.Duration
}

func finalizeScenario(res scenarioResult) scenarioResult {
	if len(res.runs) <= warmupRuns {
		return res
	}
	var pubRates, settleRates, settleDurs []float64
	for _, r := range res.runs[warmupRuns:] {
		pubRates = append(pubRates, r.pubRate)
		settleRates = append(settleRates, r.settleRate)
		settleDurs = append(settleDurs, float64(r.settleDur))
	}
	res.medPubRate = median(pubRates)
	res.medSettleRate = median(settleRates)
	res.medSettleDur = time.Duration(median(settleDurs))
	return res
}

func median(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}

func renderConcise(results []scenarioResult) string {
	var b strings.Builder
	b.WriteString("# Relay broker unmatched-delivery benchmark\n\n")
	b.WriteString("| Broker | Events | Buffer | Publish med (msg/s) | Settle med (msg/s) | " +
		"Settle completion | PG marks/event | Runner CPU (s) | Runner alloc (MB) | Correctness |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		var marks, cpus, allocs []float64
		correctness := "settled"
		for _, run := range r.runs[warmupRuns:] {
			marks = append(marks, float64(run.marksOKDelta)/float64(r.size))
			cpus = append(cpus, run.runnerCPU)
			allocs = append(allocs, megabytes(run.runnerAlloc))
		}
		for _, run := range r.runs {
			if run.samplesSettled < 3 || run.pendingFinal != 0 ||
				run.rowsDelta != 0 || run.marksOKDelta != 0 {
				correctness = "NOT SETTLED (see detail)"
			}
		}
		fmt.Fprintf(&b, "| %s | %d | %d | %.0f | %.0f | %s | %.2f | %s | %.1f | %s |\n",
			r.broker, r.size, r.buffer, r.medPubRate, r.medSettleRate,
			r.medSettleDur.Round(time.Millisecond),
			median(marks), formatSeconds(median(cpus)), median(allocs), correctness)
	}
	return b.String()
}

func renderSummary(results []scenarioResult) string {
	var b strings.Builder
	b.WriteString("# Relay broker unmatched-delivery benchmark\n\n")
	b.WriteString("Identical unmatched JSON on both brokers; one warmup run plus 3 measured " +
		"runs per scenario; medians of the measured runs.\n\n")
	writeBrokerComparison(&b, results)
	writeBrokerRunDetail(&b, results)
	writeRedisCommandDeltas(&b, results)
	writeBrokerEvidence(&b)
	return b.String()
}

func writeBrokerComparison(b *strings.Builder, results []scenarioResult) {
	b.WriteString("## Comparison (medians)\n\n")
	b.WriteString("| Broker | Events/run | Buffer | Publish median (msg/s) | " +
		"Settle median (msg/s) | Settle median (completion) | Correctness |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		correctness := "settled (samples 3/3, pending 0 every run)"
		for _, run := range r.runs {
			if run.samplesSettled < 3 || run.pendingFinal != 0 {
				correctness = "NOT SETTLED (see run detail)"
			}
		}
		fmt.Fprintf(b, "| %s | %d | %d | %.0f | %.0f | %s | %s |\n",
			r.broker, r.size, r.buffer, r.medPubRate, r.medSettleRate,
			r.medSettleDur.Round(time.Millisecond), correctness)
	}
}

func writeBrokerRunDetail(b *strings.Builder, results []scenarioResult) {
	b.WriteString("\n## Per-run detail\n\n")
	b.WriteString("| Broker | Events | Buf | Run | Publish (s) | Publish (msg/s) | " +
		"Settle (s) | Settle (msg/s) | Calls | State keys Δ | DLQ rows Δ | " +
		"PG marks OK Δ | PG mark (ms) | PG xact Δ | Broker CPU (s) | Broker mem peak | " +
		"Runner CPU (s) | Runner alloc (MB) | Heap end (MB) | Notes |\n")
	b.WriteString("|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		for _, run := range r.runs {
			label := strconv.Itoa(run.run)
			if run.warmup {
				label = "warmup"
			}
			fmt.Fprintf(b,
				"| %s | %d | %d | %s | %.2f | %.0f | %.2f | %.0f | %d | %d | %d | %d | %.1f | %d | %s | %s | %s | %.1f | %.1f | %s |\n",
				run.broker, run.size, run.buffer, label,
				run.pubDur.Seconds(), run.pubRate,
				run.settleDur.Seconds(), run.settleRate,
				run.calls, run.keysDelta, run.rowsDelta, run.marksOKDelta,
				run.marksMillis, run.pgXactDelta,
				formatSeconds(run.brokerCPU), formatBytes(run.brokerMemPeak),
				formatSeconds(run.runnerCPU),
				megabytes(run.runnerAlloc), megabytes(run.heapEnd),
				run.notes)
		}
	}
}

func writeRedisCommandDeltas(b *strings.Builder, results []scenarioResult) {
	b.WriteString("\n## Redis command deltas per run (INFO commandstats)\n\n")
	for _, r := range results {
		if r.broker != "redis" {
			continue
		}
		for _, run := range r.runs {
			if run.redisCmds == nil {
				continue
			}
			fmt.Fprintf(b, "- redis size=%d buf=%d run=%d: %s\n",
				run.size, run.buffer, run.run, formatCmds(run.redisCmds))
		}
	}
}

func writeBrokerEvidence(b *strings.Builder) {
	b.WriteString("\n## Operation evidence: measured vs source-derived\n\n")
	b.WriteString("- Measured per run: Redis `INFO commandstats` deltas (server-side " +
		"command counts inside the run window, including this harness's own " +
		"INFO/SCAN/XINFO polls), PostgreSQL settlement-mark successes and " +
		"elapsed time (test-instrumented store wrapper), `count(*)` dead-letter " +
		"row deltas (schema-isolated), NATS `/varz` aggregate samples, publishes, " +
		"and runner getrusage/memstats deltas.\n")
	b.WriteString("- Derived counters: NATS KV backing-stream message counts are " +
		"live-record counts (one retained revision per key, successful " +
		"creations) — they do NOT measure Get operations or CAS conflicts, " +
		"which are not instrumented. Redis invocation-key counts are live keys. " +
		"`pg_stat_database` deltas are database-wide and corroborate only.\n")
	b.WriteString("- Source-derived inventory (not measured here): the NATS " +
		"per-settlement sequence (KV state read, classification CAS, " +
		"settlement-authorization CAS, acknowledgment-intent write, DoubleAck, " +
		"evidence CAS with floor/readback, PostgreSQL mark skipped only when " +
		"durable state proves no rows) and Redis's three Lua scripts per " +
		"unmatched event (make-recoverable no-op, classification HSETNX, " +
		"generation-fenced ACK+retain) come from internal/broker/nats and " +
		"internal/broker/redis package code.\n\n")
	b.WriteString("Profiles: cpu-<broker>-<size>-b<buffer>-run<n>.prof per measured run, " +
		"plus heap.prof, allocs.prof, and block.prof for the whole process " +
		"(block sampled at 50µs per aggregated second; allocs is cumulative and " +
		"heap is an end-of-suite post-GC snapshot).\n")
}

func formatSeconds(v float64) string {
	if v < 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.2f", v)
}

func formatPercent(v float64) string {
	if v < 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.1f%%", v)
}

func formatBytes(v int64) string {
	if v < 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.1f", megabytes(uint64(v)))
}

func megabytes(bytes uint64) float64 {
	return float64(bytes) / (1 << 20)
}

func formatCmds(cmds map[string]int64) string {
	type kv struct {
		name string
		n    int64
	}
	pairs := make([]kv, 0, len(cmds))
	for name, n := range cmds {
		pairs = append(pairs, kv{name, n})
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].n != pairs[j].n {
			return pairs[i].n > pairs[j].n
		}
		return pairs[i].name < pairs[j].name
	})
	parts := make([]string, 0, len(pairs))
	for _, p := range pairs {
		parts = append(parts, fmt.Sprintf("%s=%d", p.name, p.n))
	}
	return strings.Join(parts, " ")
}

func logRun(t *testing.T, r runResult) {
	t.Helper()
	label := strconv.Itoa(r.run)
	if r.warmup {
		label = "warmup"
	}
	t.Logf("run=%s broker=%s size=%d buf=%d publish=%.2fs (%.0f msg/s) "+
		"settle=%.2fs (%.0f msg/s) calls=%d keysΔ=%d rowsΔ=%d marksOKΔ=%d "+
		"markTime=%.1fms brokerCPU=%s runnerCPU=%s alloc=%.1fMB heapEnd=%.1fMB",
		label, r.broker, r.size, r.buffer,
		r.pubDur.Seconds(), r.pubRate, r.settleDur.Seconds(), r.settleRate,
		r.calls, r.keysDelta, r.rowsDelta, r.marksOKDelta, r.marksMillis,
		formatSeconds(r.brokerCPU), formatSeconds(r.runnerCPU),
		megabytes(r.runnerAlloc), megabytes(r.heapEnd))
	if len(r.redisCmds) > 0 {
		t.Logf("  redis command delta: %s", formatCmds(r.redisCmds))
	}
	if r.notes != "" {
		t.Logf("  notes: %s", r.notes)
	}
}
