//go:build benchmark

package benchmarks

import (
	"fmt"
	"strings"
	"time"
)

func renderRedisSettlementReport(
	environment string, results []settlementCellResult,
	states []settlementStateVariantResult,
) string {
	var b strings.Builder
	b.WriteString("# Relay Redis settlement-boundary benchmark\n\n")
	fmt.Fprintf(&b, "Environment: %s\n\n", environment)
	b.WriteString("Scope: Redis settlement script boundary only, using a " +
		"test-owned stream/group and invocation hashes, one excluded warm-up " +
		"plus three measured runs per cell. Values in summary tables are " +
		"medians over measured runs; SD columns are sample standard " +
		"deviations across the three measured runs. Mean latency is the " +
		"median of per-run call means. Per-run call latency SD is included " +
		"in the per-run appendix. All measurements use trackReceipt=1 " +
		"(DLQ-style ACK). PostgreSQL row persistence and per-invocation " +
		"exhaustedClaim HGET validation are outside this benchmark.\n\n")
	b.WriteString("Cardinality 0 seeds a production-like __classification-only " +
		"hash (not an absent key); cardinality N seeds __classification plus " +
		"N valid exhausted markers and supplies their matched set. The " +
		"cardinality matrix therefore covers valid exhausted settlements, not " +
		"every delivery state; delivery-state fixtures are reported " +
		"separately below.\n\n")
	b.WriteString("Policy and synthetic-variant caveats:\n" +
		"- full_hgetall_lua and discovery_hgetall_client refuse malformed or " +
		"unknown non-reserved markers fail-closed. This deliberately differs " +
		"from the production lifecycle execution grammar, which treats " +
		"unparseable values as eligible to execute; settlement must not " +
		"silently ignore an ambiguous historical obligation.\n" +
		"- Canonical running/next_attempt_at markers with a future deadline " +
		"refuse; markers whose deadline has elapsed permit settlement. Lua " +
		"uses Redis TIME; the Go discovery validator uses local wall time.\n" +
		"- metadata_hget_ack is a SYNTHETIC, IDEALIZED O(1) gate. It reads a " +
		"benchmark-only field seeded directly by the benchmark. Maintenance " +
		"writes on classification, claim, backoff, retry, exhaustion, " +
		"completion, removal, and legacy/missing-metadata migration or " +
		"fallback are NOT implemented or measured. Its extra logical field " +
		"size is 29 bytes (__bench_settlement_ready=clear) per hash; Redis " +
		"MEMORY USAGE pre/post columns include hash overhead.\n" +
		"- Redis commands/call are commandstats deltas (including Lua-internal " +
		"redis.call commands) excluding benchmark INFO snapshots. Redis CPU " +
		"ms/call is the server CPU delta divided by calls. Hash bytes are " +
		"MEMORY USAGE of one representative fixture hash before and after " +
		"settlement, sampled outside the timed snapshot; INFO used_memory " +
		"deltas remain allocator-noisy.\n\n")

	for _, workload := range redisSettlementWorkloads {
		renderRedisSettlementWorkload(&b, workload.name, results)
	}
	renderRedisSettlementPerRun(&b, results)
	renderRedisSettlementStates(&b, states)
	return b.String()
}

func renderRedisSettlementWorkload(
	b *strings.Builder, workload string, results []settlementCellResult,
) {
	fmt.Fprintf(b, "## Workload: %s (medians and run SD over 3 measured runs)\n\n",
		workload)
	b.WriteString("| Card | Variant | Calls/Deliv | p50 µs | p95 µs | p99 µs | " +
		"Mean µs | Run SD p50/p95/p99/mean µs | Deliv/s | CPU ms/call | " +
		"Go allocs/call | Go B/call | Hash B pre→post | Redis cmds/call |\n")
	b.WriteString("|---:|---|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|" +
		"---:|---|\n")
	for _, res := range results {
		if res.workload != workload {
			continue
		}
		fmt.Fprintf(b,
			"| %d | %s | %d/%d | %.2f | %.2f | %.2f | %.2f | "+
				"%.2f/%.2f/%.2f/%.2f | %.0f | %.3f | %.0f | %.0f | "+
				"%d→%d | %s |\n",
			res.cardinality, res.variant, res.callCount, res.deliveryCount,
			durationMicros(res.medP50), durationMicros(res.medP95),
			durationMicros(res.medP99), durationMicros(res.medMean),
			durationMicros(res.p50SD), durationMicros(res.p95SD),
			durationMicros(res.p99SD), durationMicros(res.meanSD),
			res.medThroughput, res.medRedisCPUMs, res.medAllocs,
			res.medAllocBytes, res.medPreHashB, res.medPostHashB,
			formatSettlementCommandsPerCall(res.commandsPerCall))
	}
	b.WriteString("\n")
}

func renderRedisSettlementPerRun(
	b *strings.Builder, results []settlementCellResult,
) {
	b.WriteString("## Per-run measurements (warm-up excluded)\n\n")
	b.WriteString("One line per cell; arrays are measured runs r1,r2,r3. " +
		"lat_sd is call-level latency standard deviation inside each run. " +
		"Command counts per cell are aggregated in the tables above.\n\n")
	for _, res := range results {
		p50s := make([]string, 0, measuredRuns)
		p95s := make([]string, 0, measuredRuns)
		p99s := make([]string, 0, measuredRuns)
		means := make([]string, 0, measuredRuns)
		latSDs := make([]string, 0, measuredRuns)
		throughputs := make([]string, 0, measuredRuns)
		cpus := make([]string, 0, measuredRuns)
		allocs := make([]string, 0, measuredRuns)
		bytes := make([]string, 0, measuredRuns)
		hashB := make([]string, 0, measuredRuns)
		for _, run := range res.runs {
			if run.warmup {
				continue
			}
			p50s = append(p50s, fmt.Sprintf("%.2f",
				durationMicros(run.p50)))
			p95s = append(p95s, fmt.Sprintf("%.2f",
				durationMicros(run.p95)))
			p99s = append(p99s, fmt.Sprintf("%.2f",
				durationMicros(run.p99)))
			means = append(means, fmt.Sprintf("%.2f",
				durationMicros(run.mean)))
			latSDs = append(latSDs, fmt.Sprintf("%.2f",
				durationMicros(run.latencySD)))
			throughputs = append(throughputs,
				fmt.Sprintf("%.0f", run.throughput))
			cpus = append(cpus, fmt.Sprintf("%.3f",
				run.redisCPU*1000/float64(run.calls)))
			allocs = append(allocs, fmt.Sprintf("%.0f",
				float64(run.allocs)/float64(run.calls)))
			bytes = append(bytes, fmt.Sprintf("%.0f",
				float64(run.allocBytes)/float64(run.calls)))
			hashB = append(hashB,
				fmt.Sprintf("%d->%d", run.preHashB, run.postHashB))
		}
		fmt.Fprintf(b,
			"%s n=%d %s | p50_us=[%s] p95_us=[%s] p99_us=[%s] "+
				"mean_us=[%s] lat_sd_us=[%s] deliv_s=[%s] "+
				"cpu_ms_call=[%s] allocs_call=[%s] B_call=[%s] "+
				"hashB=[%s]\n",
			res.workload, res.cardinality, res.variant,
			strings.Join(p50s, ","), strings.Join(p95s, ","),
			strings.Join(p99s, ","), strings.Join(means, ","),
			strings.Join(latSDs, ","), strings.Join(throughputs, ","),
			strings.Join(cpus, ","), strings.Join(allocs, ","),
			strings.Join(bytes, ","), strings.Join(hashB, ","))
	}
	b.WriteString("\n")
}

func renderRedisSettlementStates(
	b *strings.Builder, states []settlementStateVariantResult,
) {
	b.WriteString("## Delivery-state fixtures\n\n")
	b.WriteString("8 sequential deliveries per cell, one run per variant; " +
		"these fixtures verify the settlement refusal/permit contract and " +
		"are not warmed latency benchmarks. The raw baseline_ack script does " +
		"not inspect markers, so it settles even refusal fixtures; gated " +
		"variants must refuse while leaving the PEL pending and writing no " +
		"terminal marker or ACK receipt.\n\n")
	seen := map[string]bool{}
	for _, state := range states {
		if seen[state.scenario] {
			continue
		}
		seen[state.scenario] = true
		fmt.Fprintf(b, "- `%s`: %s\n",
			state.scenario, state.description)
	}
	b.WriteString("\n")
	b.WriteString("| State | Variant | Expected | Observed | Calls | p50 µs | " +
		"Mean µs |\n")
	b.WriteString("|---|---|---|---|---:|---:|---:|\n")
	for _, state := range states {
		fmt.Fprintf(b, "| %s | %s | %s | %s | %d | %.2f | %.2f |\n",
			state.scenario, state.variant, state.expected, state.observed,
			state.calls, durationMicros(state.p50),
			durationMicros(state.mean))
	}
	b.WriteString("\nState-fixture notes:\n" +
		"- baseline_ack settling refusal fixtures is expected for the raw ACK " +
		"script and demonstrates it relies on the caller for terminal-state " +
		"validation.\n" +
		"- legacy_missing_metadata leaves __bench_settlement_ready absent; " +
		"the synthetic metadata gate refuses fail-closed. No legacy scan or " +
		"migration fallback cost is measured.\n" +
		"- For uncovered_exhausted and missing_matched_marker, the metadata " +
		"fixture seeds clear; metadata_hget_ack settles because it cannot " +
		"inspect markers. This exposes the synthetic variant's dependency on " +
		"complete maintenance and is not evidence that such metadata is safe.\n" +
		"- Malformed/unparseable markers fail closed in the full and discovery " +
		"gates, conflicting with the lifecycle execution grammar's fail-open " +
		"eligibility rule; settlement intentionally chooses the conservative " +
		"policy for ambiguous historical obligations.\n")
}

func durationMicros(d time.Duration) float64 {
	return float64(d) / float64(time.Microsecond)
}
