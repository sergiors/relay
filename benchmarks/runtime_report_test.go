//go:build benchmark

package benchmarks

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

type runtimeWorkerSettings struct {
	maxBufferedEvents        int
	maxConcurrentInvocations int
	maxConcurrentBuilds      int
	maxWarmContainers        int
	maxEventBytes            string
}

type runtimeRunResult struct {
	broker         string
	scenario       string
	size           int
	run            int
	workers        int
	handlersPerEv  int
	publishDur     time.Duration
	execDur        time.Duration
	settleDur      time.Duration
	totalDur       time.Duration
	pubRate        float64
	invRate        float64
	settledRate    float64
	completedEv    int
	completedInv   int
	eventP50       time.Duration
	eventP95       time.Duration
	eventP99       time.Duration
	handlerP50Ms   float64
	handlerP95Ms   float64
	handlerMeanMs  float64
	workerCPU      float64
	workerRSSPeak  int64
	brokerCPU      float64
	brokerCPUMax   float64
	brokerMemPeak  int64
	appCPU         float64
	appMemPeak     int64
	appContainers  int
	failedInv      int64
	unresolved     int64
	settlementText string
	correctness    string
	notes          []string
}

type runtimeScenarioResult struct {
	broker        string
	scenario      string
	size          int
	workers       int
	handlersPerEv int
	runtimeID     string
	runtimeBase   string
	runtimeVer    string
	settings      runtimeWorkerSettings
	runs          []runtimeRunResult
	med           runtimeRunResult
	notes         []string
}

func finalizeRuntimeScenario(res runtimeScenarioResult) runtimeScenarioResult {
	if len(res.runs) == 0 {
		return res
	}
	med := runtimeRunResult{
		broker: res.broker, scenario: res.scenario, size: res.size,
		workers: res.workers, handlersPerEv: res.handlersPerEv,
		correctness: "OK",
	}
	med.publishDur = medianDuration(res.runs, func(r runtimeRunResult) time.Duration { return r.publishDur })
	med.execDur = medianDuration(res.runs, func(r runtimeRunResult) time.Duration { return r.execDur })
	med.settleDur = medianDuration(res.runs, func(r runtimeRunResult) time.Duration { return r.settleDur })
	med.totalDur = medianDuration(res.runs, func(r runtimeRunResult) time.Duration { return r.totalDur })
	med.pubRate = medianFloat(res.runs, func(r runtimeRunResult) float64 { return r.pubRate })
	med.invRate = medianFloat(res.runs, func(r runtimeRunResult) float64 { return r.invRate })
	med.settledRate = medianFloat(res.runs, func(r runtimeRunResult) float64 { return r.settledRate })
	med.eventP50 = medianDuration(res.runs, func(r runtimeRunResult) time.Duration { return r.eventP50 })
	med.eventP95 = medianDuration(res.runs, func(r runtimeRunResult) time.Duration { return r.eventP95 })
	med.eventP99 = medianDuration(res.runs, func(r runtimeRunResult) time.Duration { return r.eventP99 })
	med.handlerP50Ms = medianFloat(res.runs, func(r runtimeRunResult) float64 { return r.handlerP50Ms })
	med.handlerP95Ms = medianFloat(res.runs, func(r runtimeRunResult) float64 { return r.handlerP95Ms })
	med.handlerMeanMs = medianFloat(res.runs, func(r runtimeRunResult) float64 { return r.handlerMeanMs })
	med.workerCPU = medianFloat(res.runs, func(r runtimeRunResult) float64 { return r.workerCPU })
	med.workerRSSPeak = medianInt64(res.runs, func(r runtimeRunResult) int64 { return r.workerRSSPeak })
	med.brokerCPU = medianFloat(res.runs, func(r runtimeRunResult) float64 { return r.brokerCPU })
	med.brokerCPUMax = medianFloat(res.runs, func(r runtimeRunResult) float64 { return r.brokerCPUMax })
	med.brokerMemPeak = medianInt64(res.runs, func(r runtimeRunResult) int64 { return r.brokerMemPeak })
	med.appCPU = medianFloat(res.runs, func(r runtimeRunResult) float64 { return r.appCPU })
	med.appMemPeak = medianInt64(res.runs, func(r runtimeRunResult) int64 { return r.appMemPeak })
	med.appContainers = int(medianFloat(res.runs, func(r runtimeRunResult) float64 { return float64(r.appContainers) }))
	med.failedInv = medianInt64(res.runs, func(r runtimeRunResult) int64 { return r.failedInv })
	med.unresolved = medianInt64(res.runs, func(r runtimeRunResult) int64 { return r.unresolved })
	med.completedEv = res.runs[0].completedEv
	med.completedInv = res.runs[0].completedInv
	med.settlementText = res.runs[0].settlementText
	for _, run := range res.runs {
		if run.correctness != "OK" {
			med.correctness = "FAIL"
		}
	}
	res.med = med
	return res
}

func medianDuration(runs []runtimeRunResult, get func(runtimeRunResult) time.Duration) time.Duration {
	values := make([]float64, 0, len(runs))
	for _, r := range runs {
		values = append(values, float64(get(r)))
	}
	return time.Duration(median(values))
}

func medianFloat(runs []runtimeRunResult, get func(runtimeRunResult) float64) float64 {
	values := make([]float64, 0, len(runs))
	for _, r := range runs {
		values = append(values, get(r))
	}
	return median(values)
}

func medianInt64(runs []runtimeRunResult, get func(runtimeRunResult) int64) int64 {
	values := make([]float64, 0, len(runs))
	for _, r := range runs {
		values = append(values, float64(get(r)))
	}
	return int64(median(values))
}

type runtimeReportInfo struct {
	settings       runtimeWorkerSettings
	versions       map[string]string
	appConcurrency int
	memoryLimit    string
	cpusLimit      string
	pidsLimit      int
}

func renderRuntimeReport(
	results []runtimeScenarioResult, info runtimeReportInfo,
) string {
	var b strings.Builder
	b.WriteString("# Relay runtime benchmark (real worker + real app containers)\n\n")
	b.WriteString("## Configuration and method\n\n")
	b.WriteString("- Matrix: one warm-up run per scenario/broker/size " +
		"(excluded; `min(size, 1000)` events), then three measured runs. Build, " +
		"image pull, worker/app preparation, and warm-container cold starts occur " +
		"before the measured windows. 1k scenarios: minimal Python, minimal Node, " +
		"~100ms simulated Python, 3-handler Node, 2-worker minimal Python. 10k " +
		"scenarios: minimal Python and minimal Node.\n")
	b.WriteString("- Worker: one Relay binary built from `./cmd` and reused for both " +
		"brokers; default worker settings parsed from its startup log: " +
		fmt.Sprintf("`MAX_BUFFERED_EVENTS=%d`, `MAX_CONCURRENT_INVOCATIONS=%d`, "+
			"`MAX_CONCURRENT_BUILDS=%d`, `MAX_WARM_CONTAINERS=%d`, `MAX_EVENT_BYTES=%s`.\n",
			info.settings.maxBufferedEvents, info.settings.maxConcurrentInvocations,
			info.settings.maxConcurrentBuilds, info.settings.maxWarmContainers,
			info.settings.maxEventBytes))
	b.WriteString(fmt.Sprintf("- Apps: identical templates/workloads/payload on both "+
		"brokers; explicit per-app `concurrency: %d` (template default); "+
		"per-container limits `memory: %s`, `cpus: %s`, `pids: %d`; template "+
		"`timeout: 30s`, `retries: 0`.\n", info.appConcurrency, info.memoryLimit,
		info.cpusLimit, info.pidsLimit))
	b.WriteString("- Runtime versions: " + formatRuntimeVersions(info.versions) + ".\n")
	b.WriteString("- Persistence: Redis sets `REDIS_STREAM_RETENTION=24h` " +
		"(`XTRIM ... ACKED`; no trim inside a short run) and " +
		"`REDIS_INVOCATION_RETENTION=48h` terminal TTL after ACK; NATS uses " +
		"Relay-created WorkQueue stream with file storage, unlimited age/capacity, " +
		"14-day duplicate window, `MaxAckPending=1000`, `AckWait=30s`, and a " +
		"file-backed KV bucket (history 1) with the shared 48h terminal cleanup " +
		"(not reached in a short run); Redis retention variables are not read by " +
		"NATS. Both brokers use `DLQ_RETENTION=168h`, `STATS_RETENTION=168h`, and " +
		"a fresh isolated PostgreSQL schema per broker/scenario/size with DLQ rows " +
		"verified zero. Scoped Compose test services differ in storage durability: " +
		"Redis has `appendonly=no`, the default RDB save policy (`3600 1`, " +
		"`300 100`, `60 10000`), and `/data` on the container filesystem with no " +
		"mounted volume; NATS mounts a named `nats-data` volume at `/data` and " +
		"uses JetStream file storage. This describes the scoped test services, not " +
		"a universal production deployment.\n")
	b.WriteString("- Phases: events are published sequentially one-by-one while the " +
		"prepared worker consumes concurrently, so publish overlaps execution. " +
		"`exec/cb` = publish start through final expected handler callback; " +
		"`settle` = final callback through confirmed source settlement; `total` = " +
		"exec/cb + settle. Event latency is publish issue through the final " +
		"callback for that unique event ID. Handler work is handler-reported " +
		"elapsed before its callback; Relay attempt mean is the " +
		"`relay_handler_duration_seconds` sum/count delta from the worker's " +
		"metrics endpoint.\n")
	b.WriteString("- Settlement polling continues after callbacks while resources " +
		"are sampled; Redis and NATS use different settlement queries, so broker " +
		"resource values include harness polling overhead.\n")
	b.WriteString("- Confirmed settlement: Redis group PEL/lag zero; NATS consumer " +
		"`NumPending`/`NumAckPending` and WorkQueue stream messages zero. Exact " +
		"expected callback counts, per-handler invocation counters, zero failed " +
		"invocations, zero broker reclaims/DLQ entries, and zero PostgreSQL DLQ " +
		"rows are asserted every run.\n")
	b.WriteString("- Resources: Relay CPU/RSS are `/proc` totals for the Relay " +
		"binary process(es), with RSS sampled every 100ms; app CPU/memory are " +
		"Docker stats working-set values for the test node's event containers " +
		"(sampled every 1s; CPU is the cumulative container-usage delta). Redis " +
		"CPU/memory come from `INFO`; NATS memory peak and instantaneous CPU% " +
		"come from `/varz` when reachable (NATS CPU seconds are `n/a`). Periodic " +
		"resource sampling runs inside the measured windows. Shared-daemon/DinD " +
		"scheduling noise applies; these numbers are not Docker Desktop capacity " +
		"claims.\n")

	b.WriteString("\n## Summary (medians of 3 measured runs): throughput and latency\n\n")
	b.WriteString("| Broker | Scenario | Workers | Events | Inv/ev | Done ev/inv | " +
		"Publish s | Exec/cb s | Settle s | Total s | Published ev/s | " +
		"Completed inv/s | Settled ev/s | Event latency p50/p95/p99 ms | " +
		"Handler work p50/p95 ms | Relay handler mean ms | OK |\n")
	b.WriteString("|---|---|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---|---|---:|---|\n")
	for _, r := range results {
		m := r.med
		fmt.Fprintf(&b,
			"| %s | %s | %d | %d | %d | %d/%d | %.3f | %.3f | %.3f | %.3f | "+
				"%.1f | %.1f | %.1f | %s | %.3f / %.3f | %.3f | %s |\n",
			r.broker, r.scenario, r.workers, r.size, r.handlersPerEv,
			m.completedEv, m.completedInv,
			m.publishDur.Seconds(), m.execDur.Seconds(),
			m.settleDur.Seconds(), m.totalDur.Seconds(),
			m.pubRate, m.invRate, m.settledRate,
			formatLatencyTriplet(m.eventP50, m.eventP95, m.eventP99),
			m.handlerP50Ms, m.handlerP95Ms, m.handlerMeanMs, m.correctness)
	}

	b.WriteString("\n## Summary (medians of 3 measured runs): resources and correctness\n\n")
	b.WriteString("| Broker | Scenario | Relay CPU s | Relay RSS MB | Broker CPU s | " +
		"Broker CPU max % | Broker mem MB | App CPU s | App mem MB | App ctrs | " +
		"Failed inv | Unresolved | Settlement detail | OK |\n")
	b.WriteString("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|\n")
	for _, r := range results {
		m := r.med
		fmt.Fprintf(&b,
			"| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %d | %d | %s | %s |\n",
			r.broker, r.scenario,
			formatSecondsPrecise(m.workerCPU), formatMB(m.workerRSSPeak),
			formatSecondsPrecise(m.brokerCPU), formatPercentN(m.brokerCPUMax),
			formatMB(m.brokerMemPeak), formatSecondsPrecise(m.appCPU),
			formatMB(m.appMemPeak), formatOptionalInt(m.appContainers, -1),
			m.failedInv, m.unresolved, m.settlementText, m.correctness)
	}

	b.WriteString("\n## Individual measured runs: throughput and latency\n\n")
	b.WriteString("| Broker | Scenario | Run | Events | Done ev/inv | Publish s | " +
		"Exec/cb s | Settle s | Total s | Published ev/s | Completed inv/s | " +
		"Settled ev/s | Event latency p50/p95/p99 ms | Handler work p50/p95 ms | " +
		"Relay handler mean ms |\n")
	b.WriteString("|---|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---|---|---:|\n")
	for _, r := range results {
		for _, run := range r.runs {
			fmt.Fprintf(&b,
				"| %s | %s | %d | %d | %d/%d | %.3f | %.3f | %.3f | %.3f | "+
					"%.1f | %.1f | %.1f | %s | %.3f / %.3f | %.3f |\n",
				run.broker, run.scenario, run.run, run.size,
				run.completedEv, run.completedInv,
				run.publishDur.Seconds(), run.execDur.Seconds(),
				run.settleDur.Seconds(), run.totalDur.Seconds(),
				run.pubRate, run.invRate, run.settledRate,
				formatLatencyTriplet(run.eventP50, run.eventP95, run.eventP99),
				run.handlerP50Ms, run.handlerP95Ms, run.handlerMeanMs)
		}
	}

	b.WriteString("\n## Individual measured runs: resources and correctness\n\n")
	b.WriteString("| Broker | Scenario | Run | Relay CPU s | Relay RSS MB | " +
		"Broker CPU s | Broker CPU max % | Broker mem MB | App CPU s | App mem MB | " +
		"App ctrs | Failed inv | Unresolved | Source settlement | OK |\n")
	b.WriteString("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|\n")
	for _, r := range results {
		for _, run := range r.runs {
			fmt.Fprintf(&b,
				"| %s | %s | %d | %s | %s | %s | %s | %s | %s | %s | %s | %d | %d | %s | %s |\n",
				run.broker, run.scenario, run.run,
				formatSecondsPrecise(run.workerCPU), formatMB(run.workerRSSPeak),
				formatSecondsPrecise(run.brokerCPU), formatPercentN(run.brokerCPUMax),
				formatMB(run.brokerMemPeak), formatSecondsPrecise(run.appCPU),
				formatMB(run.appMemPeak), formatOptionalInt(run.appContainers, -1),
				run.failedInv, run.unresolved, run.settlementText, run.correctness)
		}
	}

	notes := collectRuntimeNotes(results)
	if len(notes) > 0 {
		b.WriteString("\n## Notes\n\n")
		for _, note := range notes {
			b.WriteString("- " + note + "\n")
		}
	}
	return b.String()
}

func collectRuntimeNotes(results []runtimeScenarioResult) []string {
	seen := make(map[string]bool)
	var notes []string
	add := func(note string) {
		if note == "" || seen[note] {
			return
		}
		seen[note] = true
		notes = append(notes, note)
	}
	for _, r := range results {
		for _, note := range r.notes {
			add(r.broker + "/" + r.scenario + ": " + note)
		}
		for _, run := range r.runs {
			for _, note := range run.notes {
				add(r.broker + "/" + r.scenario + " run " + strconv.Itoa(run.run) + ": " + note)
			}
		}
	}
	sort.Strings(notes)
	return notes
}

func formatRuntimeVersions(versions map[string]string) string {
	if len(versions) == 0 {
		return "n/a"
	}
	keys := make([]string, 0, len(versions))
	for k := range versions {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("`%s` (%s)", k, versions[k]))
	}
	return strings.Join(parts, ", ")
}

func formatSecondsPrecise(v float64) string {
	if v < 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.3f", v)
}

func formatMB(v int64) string {
	if v < 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.1f", megabytes(uint64(v)))
}

func formatPercentN(v float64) string {
	if v < 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.1f", v)
}

func formatOptionalInt(v, unset int) string {
	if v == unset || v < 0 {
		return "n/a"
	}
	return strconv.Itoa(v)
}

func formatLatencyTriplet(p50, p95, p99 time.Duration) string {
	return fmt.Sprintf("%.1f / %.1f / %.1f",
		float64(p50)/float64(time.Millisecond),
		float64(p95)/float64(time.Millisecond),
		float64(p99)/float64(time.Millisecond))
}
