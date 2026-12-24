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
	broker               string
	scenario             string
	workload             string
	profile              string
	topology             string
	size                 int
	run                  int
	workers              int
	handlersPerEv        int
	publishDur           time.Duration
	execDur              time.Duration
	settleDur            time.Duration
	totalDur             time.Duration
	pubRate              float64
	invRate              float64
	settledRate          float64
	completedEv          int
	completedInv         int
	eventP50             time.Duration
	eventP95             time.Duration
	eventP99             time.Duration
	handlerP50Ms         float64
	handlerP95Ms         float64
	handlerMeanMs        float64
	workerCPU            float64
	workerRSSPeak        int64
	brokerCPU            float64
	brokerCPUMax         float64
	brokerMemPeak        int64
	appCPU               float64
	appMemPeak           int64
	appContainers        int
	failedInv            int64
	redisMessageReclaims int64
	handlerRetries       int64
	unresolved           int64
	settlementText       string
	timingIntervals      int
	maxConcurrent        int
	overlapInvocations   int
	overlapPairs         int64
	orderDeviations      int
	correctness          string
	notes                []string
}

type runtimeScenarioResult struct {
	broker        string
	brokerVersion string
	scenario      string
	workload      string
	profile       string
	topology      string
	size          int
	workers       int
	handlersPerEv int
	apps          []runtimeBaselineApp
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
		broker: res.broker, scenario: res.scenario, workload: res.workload,
		profile: res.profile, topology: res.topology, size: res.size,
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
	med.redisMessageReclaims = medianInt64(res.runs, func(r runtimeRunResult) int64 { return r.redisMessageReclaims })
	med.handlerRetries = medianInt64(res.runs, func(r runtimeRunResult) int64 { return r.handlerRetries })
	med.unresolved = medianInt64(res.runs, func(r runtimeRunResult) int64 { return r.unresolved })
	med.timingIntervals = int(medianFloat(res.runs, func(r runtimeRunResult) float64 { return float64(r.timingIntervals) }))
	med.maxConcurrent = int(medianFloat(res.runs, func(r runtimeRunResult) float64 { return float64(r.maxConcurrent) }))
	med.overlapInvocations = int(medianFloat(res.runs, func(r runtimeRunResult) float64 { return float64(r.overlapInvocations) }))
	med.overlapPairs = medianInt64(res.runs, func(r runtimeRunResult) int64 { return r.overlapPairs })
	med.orderDeviations = int(medianFloat(res.runs, func(r runtimeRunResult) float64 { return float64(r.orderDeviations) }))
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
	settings        runtimeWorkerSettings
	versions        map[string]string
	brokers         map[string]string
	platform        runtimePlatformMetadata
	source          runtimeBaselineSource
	availableCPUs   int
	dockerVersion   string
	postgresVersion string
	appConcurrency  int
	memoryLimit     string
	cpusLimit       string
	pidsLimit       int
	isolatedRuns    int
}

func renderRuntimeReport(
	results []runtimeScenarioResult, info runtimeReportInfo,
) string {
	var b strings.Builder
	b.WriteString("# Relay runtime benchmark (real worker + real app containers)\n\n")
	b.WriteString("## Configuration and method\n\n")
	b.WriteString(fmt.Sprintf("- Workloads per scenario/broker: an isolated-event workload "+
		"(one event per run; one excluded warm-up run then %d measured runs) "+
		"reported separately from multi-event throughput (warm-up "+
		"`min(size, %d)` events then %d measured runs per throughput size). "+
		"Build, image pull, worker/app preparation, and warm-container cold "+
		"starts occur before the measured windows.\n",
		info.isolatedRuns, runtimeBenchmarkWarmupCap, measuredRuns))
	b.WriteString("- Bounded representative matrix: the scenarios, profiles, " +
		"topologies, handler work, and per-event invocation counts are listed in " +
		"the tables below and in the external baseline document. Same-app means " +
		"one app with multiple matching handlers per event; cross-app means " +
		"multiple apps each with a matching handler per event. Every per-event " +
		"invocation has a distinct app/handler identity.\n")
	b.WriteString("- Profiles: " + formatDefinitionMap(runtimeProfileDefinitions()) + ".\n")
	b.WriteString("- Topologies: " + formatDefinitionMap(runtimeTopologyDefinitions()) + ".\n")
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
	if info.source.Head != "" || info.source.WorktreeFingerprint != "" {
		b.WriteString(fmt.Sprintf("- Source: HEAD `%s`; worktree fingerprint `%s` "+
			"(dirty: %t; %s).\n", info.source.Head,
			info.source.WorktreeFingerprint, info.source.Dirty,
			info.source.FingerprintMethod))
	}
	if info.platform.OS != "" || info.platform.Kernel != "" || info.platform.Arch != "" {
		b.WriteString(fmt.Sprintf("- Platform: `%s` kernel `%s` `%s`; Go `%s`.\n",
			info.platform.OS, info.platform.Kernel, info.platform.Arch,
			info.platform.GoVersion))
	}
	b.WriteString("- Environment: available CPUs " + formatAvailableCPUs(info.availableCPUs) +
		"; Docker version " + formatEnvironmentVersion(info.dockerVersion) +
		"; PostgreSQL version " + formatEnvironmentVersion(info.postgresVersion) + ".\n")
	b.WriteString("- Runtime versions: " + formatRuntimeVersions(info.versions) + ".\n")
	b.WriteString("- Broker versions: " + formatRuntimeVersions(info.brokers) + ".\n")
	b.WriteString("- Persistence: Redis sets `REDIS_STREAM_RETENTION=24h` " +
		"(`XTRIM ... ACKED`; no trim inside a short run) and " +
		"`REDIS_INVOCATION_RETENTION=48h` terminal TTL after ACK; NATS uses " +
		"Relay-created WorkQueue stream with file storage, unlimited age/capacity, " +
		"14-day duplicate window, `MaxAckPending=1000`, `AckWait=30s`, and a " +
		"file-backed KV bucket (history 1) with the shared 48h terminal cleanup " +
		"(not reached in a short run); Redis retention variables are not read by " +
		"NATS. Both brokers use `DLQ_RETENTION=168h`, `STATS_RETENTION=168h`, and " +
		"a fresh isolated PostgreSQL schema per broker/scenario/workload/size " +
		"with DLQ rows verified zero. Scoped Compose test services differ in " +
		"storage durability: Redis has `appendonly=no`, the default RDB save " +
		"policy (`3600 1`, `300 100`, `60 10000`), and `/data` on the container " +
		"filesystem with no mounted volume; NATS mounts a named `nats-data` " +
		"volume at `/data` and uses JetStream file storage. This describes the " +
		"scoped test services, not a universal production deployment.\n")
	b.WriteString("- Timing windows: events are published sequentially one-by-one while the " +
		"prepared worker consumes concurrently, so publish may overlap execution. " +
		"`exec/cb` = publish start through final expected handler callback; " +
		"`settle` = final callback through confirmed source settlement; `total` = " +
		"exec/cb + settle. Event latency is publish issue through the final " +
		"callback for that unique event ID. Handler work is handler-reported " +
		"elapsed before its callback; Relay attempt mean is the " +
		"`relay_handler_duration_seconds` sum/count delta from the worker's " +
		"metrics endpoint.\n")
	b.WriteString("- Execution overlap is observed, not assumed: handler callbacks " +
		"report start/end wall-clock timestamps; each run reports valid timing " +
		"intervals, maximum concurrent invocations, overlapping invocations, and " +
		"overlap pairs. Callback arrival order variants are recorded as an " +
		"observation only and never fail correctness.\n")
	b.WriteString("- Settlement polling continues after callbacks while resources " +
		"are sampled; Redis and NATS use different settlement queries, so broker " +
		"resource values include harness polling overhead.\n")
	b.WriteString("- Confirmed settlement: Redis group PEL/lag zero; NATS consumer " +
		"`NumPending`/`NumAckPending` and WorkQueue stream messages zero. Exact " +
		"expected callback counts per distinct app/handler invocation identity, " +
		"per-handler invocation counters, zero failed invocations, zero handler " +
		"retries, zero DLQ entries, and zero PostgreSQL DLQ rows are asserted " +
		"every run. Redis message reclaims are reported per run as aggregate " +
		"worker metric counts and do not alone fail correctness for this " +
		"at-least-once workload; the benchmark does not attribute reclaims to " +
		"unique events.\n")
	b.WriteString("- Resources: Relay CPU/RSS are `/proc` totals for the Relay " +
		"binary process(es), with RSS sampled every 100ms; app CPU/memory are " +
		"Docker stats working-set values for the test node's event containers " +
		"(sampled every 1s; CPU is the cumulative container-usage delta). Redis " +
		"CPU/memory come from `INFO`; NATS memory peak and instantaneous CPU% " +
		"come from `/varz` when reachable (NATS CPU seconds are `n/a`). Periodic " +
		"resource sampling runs inside the measured windows. Shared-daemon/DinD " +
		"scheduling noise applies; these numbers are not Docker Desktop capacity " +
		"claims.\n")

	b.WriteString("\n## Isolated-event latency (one event per run, separate from multi-event throughput)\n\n")
	b.WriteString("| Broker | Scenario | Profile | Topology | Inv/ev | Samples | " +
		"Latency p50/p95/max ms | Sample latencies ms | Exec/cb s | Settle s | " +
		"Redis message reclaims | Handler retries | OK |\n")
	b.WriteString("|---|---|---|---|---:|---:|---|---|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		if r.workload != runtimeWorkloadIsolated {
			continue
		}
		m := r.med
		samples := make([]time.Duration, 0, len(r.runs))
		for _, run := range r.runs {
			samples = append(samples, run.eventP50)
		}
		sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
		list := make([]string, 0, len(samples))
		for _, sample := range samples {
			list = append(list, fmt.Sprintf("%.2f", float64(sample)/float64(time.Millisecond)))
		}
		fmt.Fprintf(&b,
			"| %s | %s | %s | %s | %d | %d | %.2f / %.2f / %.2f ms | %s | %.3f | %.3f | %d | %d | %s |\n",
			r.broker, r.scenario, r.profile, r.topology, r.handlersPerEv,
			len(samples),
			float64(runtimeDurationPercentile(samples, 0.50))/float64(time.Millisecond),
			float64(runtimeDurationPercentile(samples, 0.95))/float64(time.Millisecond),
			float64(samples[len(samples)-1])/float64(time.Millisecond),
			strings.Join(list, ", "),
			m.execDur.Seconds(), m.settleDur.Seconds(),
			m.redisMessageReclaims, m.handlerRetries, m.correctness)
	}

	b.WriteString("\n## Summary (medians of measured runs): throughput and latency\n\n")
	b.WriteString("| Broker | Scenario | Profile | Topology | Workers | Events | Inv/ev | Done ev/inv | " +
		"Publish s | Exec/cb s | Settle s | Total s | Published ev/s | " +
		"Completed inv/s | Settled ev/s | Event latency p50/p95/p99 ms | " +
		"Handler work p50/p95 ms | Relay handler mean ms | OK |\n")
	b.WriteString("|---|---|---|---|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---|---|---:|---|\n")
	for _, r := range results {
		if r.workload != runtimeWorkloadThroughput {
			continue
		}
		m := r.med
		fmt.Fprintf(&b,
			"| %s | %s | %s | %s | %d | %d | %d | %d/%d | %.3f | %.3f | %.3f | %.3f | "+
				"%.1f | %.1f | %.1f | %s | %.3f / %.3f | %.3f | %s |\n",
			r.broker, r.scenario, r.profile, r.topology, r.workers, r.size,
			r.handlersPerEv, m.completedEv, m.completedInv,
			m.publishDur.Seconds(), m.execDur.Seconds(),
			m.settleDur.Seconds(), m.totalDur.Seconds(),
			m.pubRate, m.invRate, m.settledRate,
			formatLatencyTriplet(m.eventP50, m.eventP95, m.eventP99),
			m.handlerP50Ms, m.handlerP95Ms, m.handlerMeanMs, m.correctness)
	}

	b.WriteString("\n## Summary (medians of measured runs): resources and correctness\n\n")
	b.WriteString("| Broker | Scenario | Profile | Topology | Relay CPU s | Relay RSS MB | " +
		"Broker CPU s | Broker CPU max % | Broker mem MB | App CPU s | App mem MB | " +
		"App ctrs | Failed inv | Redis message reclaims | Handler retries | " +
		"Unresolved | Settlement detail | OK |\n")
	b.WriteString("|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|\n")
	for _, r := range results {
		if r.workload != runtimeWorkloadThroughput {
			continue
		}
		m := r.med
		fmt.Fprintf(&b,
			"| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %d | %d | %d | %d | %s | %s |\n",
			r.broker, r.scenario, r.profile, r.topology,
			formatSecondsPrecise(m.workerCPU), formatMB(m.workerRSSPeak),
			formatSecondsPrecise(m.brokerCPU), formatPercentN(m.brokerCPUMax),
			formatMB(m.brokerMemPeak), formatSecondsPrecise(m.appCPU),
			formatMB(m.appMemPeak), formatOptionalInt(m.appContainers, -1),
			m.failedInv, m.redisMessageReclaims, m.handlerRetries,
			m.unresolved, m.settlementText, m.correctness)
	}

	b.WriteString("\n## Summary (medians of measured runs): observed execution overlap and callback order\n\n")
	b.WriteString("| Broker | Scenario | Workload | Profile | Topology | Inv/ev | " +
		"Timing intervals | Max concurrent | Overlapping inv | Overlap pairs | " +
		"Callback order variants | OK |\n")
	b.WriteString("|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		m := r.med
		maxConcurrent := "n/a"
		overlapInvocations := "n/a"
		overlapPairs := "n/a"
		if m.timingIntervals > 0 {
			maxConcurrent = strconv.Itoa(m.maxConcurrent)
			overlapInvocations = strconv.Itoa(m.overlapInvocations)
			overlapPairs = strconv.FormatInt(m.overlapPairs, 10)
		}
		fmt.Fprintf(&b,
			"| %s | %s | %s | %s | %s | %d | %d | %s | %s | %s | %d | %s |\n",
			r.broker, r.scenario, r.workload, r.profile, r.topology,
			r.handlersPerEv, m.timingIntervals, maxConcurrent,
			overlapInvocations, overlapPairs, m.orderDeviations, m.correctness)
	}

	b.WriteString("\n## Individual isolated-event runs\n\n")
	b.WriteString("| Broker | Scenario | Run | Inv/ev | Event latency ms | " +
		"Exec/cb s | Settle s | Total s | Max concurrent | Overlap inv | " +
		"Order variants | Redis message reclaims | Handler retries | OK |\n")
	b.WriteString("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		if r.workload != runtimeWorkloadIsolated {
			continue
		}
		for _, run := range r.runs {
			fmt.Fprintf(&b,
				"| %s | %s | %d | %d | %.2f | %.3f | %.3f | %.3f | %s | %s | %d | %d | %d | %s |\n",
				run.broker, run.scenario, run.run, run.handlersPerEv,
				float64(run.eventP50)/float64(time.Millisecond),
				run.execDur.Seconds(), run.settleDur.Seconds(),
				run.totalDur.Seconds(),
				formatOverlapObserved(run, strconv.Itoa(run.maxConcurrent)),
				formatOverlapObserved(run, strconv.Itoa(run.overlapInvocations)),
				run.orderDeviations, run.redisMessageReclaims,
				run.handlerRetries, run.correctness)
		}
	}

	b.WriteString("\n## Individual throughput runs: throughput and latency\n\n")
	b.WriteString("| Broker | Scenario | Profile | Topology | Run | Events | Done ev/inv | " +
		"Publish s | Exec/cb s | Settle s | Total s | Published ev/s | Completed inv/s | " +
		"Settled ev/s | Event latency p50/p95/p99 ms | Handler work p50/p95 ms | " +
		"Relay handler mean ms |\n")
	b.WriteString("|---|---|---|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---|---|---:|\n")
	for _, r := range results {
		if r.workload != runtimeWorkloadThroughput {
			continue
		}
		for _, run := range r.runs {
			fmt.Fprintf(&b,
				"| %s | %s | %s | %s | %d | %d | %d/%d | %.3f | %.3f | %.3f | %.3f | "+
					"%.1f | %.1f | %.1f | %s | %.3f / %.3f | %.3f |\n",
				run.broker, run.scenario, run.profile, run.topology,
				run.run, run.size, run.completedEv, run.completedInv,
				run.publishDur.Seconds(), run.execDur.Seconds(),
				run.settleDur.Seconds(), run.totalDur.Seconds(),
				run.pubRate, run.invRate, run.settledRate,
				formatLatencyTriplet(run.eventP50, run.eventP95, run.eventP99),
				run.handlerP50Ms, run.handlerP95Ms, run.handlerMeanMs)
		}
	}

	b.WriteString("\n## Individual throughput runs: resources, overlap, and correctness\n\n")
	b.WriteString("| Broker | Scenario | Profile | Topology | Run | Relay CPU s | " +
		"Relay RSS MB | Broker CPU s | Broker CPU max % | Broker mem MB | " +
		"App CPU s | App mem MB | App ctrs | Max concurrent | Overlap inv | " +
		"Overlap pairs | Order variants | Failed inv | Redis message reclaims | " +
		"Handler retries | Unresolved | Source settlement | OK |\n")
	b.WriteString("|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|\n")
	for _, r := range results {
		if r.workload != runtimeWorkloadThroughput {
			continue
		}
		for _, run := range r.runs {
			fmt.Fprintf(&b,
				"| %s | %s | %s | %s | %d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %d | %d | %d | %d | %d | %s | %s |\n",
				run.broker, run.scenario, run.profile, run.topology, run.run,
				formatSecondsPrecise(run.workerCPU), formatMB(run.workerRSSPeak),
				formatSecondsPrecise(run.brokerCPU), formatPercentN(run.brokerCPUMax),
				formatMB(run.brokerMemPeak), formatSecondsPrecise(run.appCPU),
				formatMB(run.appMemPeak), formatOptionalInt(run.appContainers, -1),
				formatOverlapObserved(run, strconv.Itoa(run.maxConcurrent)),
				formatOverlapObserved(run, strconv.Itoa(run.overlapInvocations)),
				formatOverlapObserved(run, strconv.FormatInt(run.overlapPairs, 10)),
				run.orderDeviations, run.failedInv, run.redisMessageReclaims,
				run.handlerRetries, run.unresolved, run.settlementText,
				run.correctness)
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

func renderRuntimeSummary(
	results []runtimeScenarioResult, info runtimeReportInfo, doc runtimeBaselineDocument,
) string {
	var b strings.Builder
	b.WriteString("# Relay event-handler execution benchmark summary\n\n")
	b.WriteString("This is a concise human-readable summary stored beside the machine-readable results JSON. It contains no URIs, payloads, secrets, actual app names, or event IDs.\n\n")
	b.WriteString("## Run status\n\n")
	if doc.Complete {
		b.WriteString(fmt.Sprintf("- Status: `complete` (%d/%d planned cells completed, no failures).\n\n",
			doc.CompletedCells, doc.ExpectedCells))
	} else {
		b.WriteString(fmt.Sprintf("- Status: `incomplete` (%d/%d planned cells completed; %d failure(s)).\n",
			doc.CompletedCells, doc.ExpectedCells, len(doc.Failures)))
		var incomplete []string
		for _, cell := range doc.Cells {
			if cell.Status == "complete" {
				continue
			}
			incomplete = append(incomplete, fmt.Sprintf("%s/%s/%s/%d=%s",
				cell.Scenario, cell.Broker, cell.Workload, cell.Size, cell.Status))
		}
		if len(incomplete) > 0 {
			b.WriteString("- Non-complete cells: " + strings.Join(incomplete, ", ") + ".\n")
		}
		for _, failure := range doc.Failures {
			cell := failure.Stage
			if failure.Scenario != "" {
				cell = fmt.Sprintf("%s/%s/%s/%d",
					failure.Scenario, failure.Broker, failure.Workload, failure.Size)
			}
			b.WriteString(fmt.Sprintf("- Failure [%s]: %s\n", cell, failure.Error))
		}
		b.WriteString("\n")
	}
	b.WriteString("## Source and environment\n\n")
	if info.source.Head != "" || info.source.WorktreeFingerprint != "" {
		fmt.Fprintf(&b, "- Source HEAD: `%s`\n- Worktree fingerprint: `%s` (dirty: %t; %s)\n",
			info.source.Head, info.source.WorktreeFingerprint, info.source.Dirty,
			info.source.FingerprintMethod)
	}
	if info.platform.OS != "" || info.platform.Kernel != "" || info.platform.Arch != "" {
		fmt.Fprintf(&b, "- Platform: `%s` kernel `%s` `%s`; Go `%s`\n",
			info.platform.OS, info.platform.Kernel, info.platform.Arch,
			info.platform.GoVersion)
	}
	b.WriteString("- Available CPUs: " + formatAvailableCPUs(info.availableCPUs) +
		"; Docker version: " + formatEnvironmentVersion(info.dockerVersion) +
		"; PostgreSQL version: " + formatEnvironmentVersion(info.postgresVersion) + "\n")
	b.WriteString("- Runtimes: " + formatRuntimeVersions(info.versions) + "\n")
	b.WriteString("- Brokers: " + formatRuntimeVersions(info.brokers) + "\n")
	b.WriteString(fmt.Sprintf("- Worker settings: `MAX_BUFFERED_EVENTS=%d`, "+
		"`MAX_CONCURRENT_INVOCATIONS=%d`, `MAX_CONCURRENT_BUILDS=%d`, "+
		"`MAX_WARM_CONTAINERS=%d`, `MAX_EVENT_BYTES=%s`; app concurrency %d, "+
		"memory %s, cpus %s, pids %d, handler timeout %s.\n",
		info.settings.maxBufferedEvents, info.settings.maxConcurrentInvocations,
		info.settings.maxConcurrentBuilds, info.settings.maxWarmContainers,
		info.settings.maxEventBytes, info.appConcurrency, info.memoryLimit,
		info.cpusLimit, info.pidsLimit, runtimeHandlerTimeout))
	b.WriteString("\n## Workload and selected matrix\n\n")
	b.WriteString(fmt.Sprintf("- Isolated-event workload: one event per run, %d measured runs after one excluded warm-up.\n", info.isolatedRuns))
	b.WriteString(fmt.Sprintf("- Multi-event throughput: %d measured runs after one excluded warm-up of `min(size, %d)` events.\n", measuredRuns, runtimeBenchmarkWarmupCap))
	b.WriteString("- Profiles: " + formatDefinitionMap(runtimeProfileDefinitions()) + ".\n")
	b.WriteString("- Topologies: " + formatDefinitionMap(runtimeTopologyDefinitions()) + ".\n")
	matrixScope, omitted := runtimeMatrixScope()
	b.WriteString("- Matrix scope: " + matrixScope + ".\n")
	b.WriteString("- Omitted combinations: " + omitted + ".\n\n")

	type summaryScenario struct {
		name     string
		profile  string
		topology string
		apps     []runtimeBaselineApp
		inv      int
		sizes    []int
		sizeSeen map[int]bool
	}
	var order []string
	scenarios := make(map[string]*summaryScenario)
	for _, r := range results {
		entry, ok := scenarios[r.scenario]
		if !ok {
			entry = &summaryScenario{
				name: r.scenario, profile: r.profile, topology: r.topology,
				apps: r.apps, inv: r.handlersPerEv,
				sizeSeen: make(map[int]bool),
			}
			scenarios[r.scenario] = entry
			order = append(order, r.scenario)
		}
		if r.workload == runtimeWorkloadThroughput && !entry.sizeSeen[r.size] {
			entry.sizeSeen[r.size] = true
			entry.sizes = append(entry.sizes, r.size)
		}
	}
	b.WriteString("| Scenario | Profile | Topology | Inv/ev | Throughput events | Apps -> handlers |\n")
	b.WriteString("|---|---|---|---:|---|---|\n")
	for _, name := range order {
		entry := scenarios[name]
		sizeParts := make([]string, 0, len(entry.sizes))
		for _, size := range entry.sizes {
			sizeParts = append(sizeParts, strconv.Itoa(size))
		}
		appParts := make([]string, 0, len(entry.apps))
		for _, app := range entry.apps {
			handlers := make([]string, 0, len(app.Handlers))
			for _, handler := range app.Handlers {
				handlers = append(handlers, strings.TrimPrefix(handler.Name, "handler."))
			}
			appParts = append(appParts, app.Label+":{"+strings.Join(handlers, ",")+"}")
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %d | %s | %s |\n",
			entry.name, entry.profile, entry.topology, entry.inv,
			strings.Join(sizeParts, ","), strings.Join(appParts, " "))
	}

	b.WriteString("\n## Isolated-event latency (medians of measured single-event runs)\n\n")
	b.WriteString("| Broker | Scenario | Profile | Topology | Inv/ev | Samples | Latency p50/p95/max ms | Max concurrent | Overlapping inv | Order variants | Redis message reclaims | Handler retries | OK |\n")
	b.WriteString("|---|---|---|---|---:|---:|---|---:|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		if r.workload != runtimeWorkloadIsolated {
			continue
		}
		samples := runtimeIsolatedLatencySamples(r)
		m := r.med
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %d | %d | %.2f / %.2f / %.2f ms | %s | %s | %d | %d | %d | %s |\n",
			r.broker, r.scenario, r.profile, r.topology, r.handlersPerEv,
			len(samples),
			float64(runtimeDurationPercentile(samples, 0.50))/float64(time.Millisecond),
			float64(runtimeDurationPercentile(samples, 0.95))/float64(time.Millisecond),
			float64(samples[len(samples)-1])/float64(time.Millisecond),
			formatOverlapObserved(m, strconv.Itoa(m.maxConcurrent)),
			formatOverlapObserved(m, strconv.Itoa(m.overlapInvocations)),
			m.orderDeviations, m.redisMessageReclaims, m.handlerRetries,
			m.correctness)
	}

	b.WriteString("\n## Multi-event throughput (medians of measured runs)\n\n")
	b.WriteString("| Broker | Scenario | Profile | Topology | Events | Inv/ev | Settled ev/s | Total s | Exec/cb s | Settle s | Event latency p50/p95 ms | Handler work p50/p95 ms | Max concurrent | Overlapping inv | Overlap pairs | Order variants | Failed inv | Redis message reclaims | Handler retries | Unresolved | OK |\n")
	b.WriteString("|---|---|---|---|---:|---:|---:|---:|---:|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, r := range results {
		if r.workload != runtimeWorkloadThroughput {
			continue
		}
		m := r.med
		fmt.Fprintf(&b,
			"| %s | %s | %s | %s | %d | %d | %.1f | %.3f | %.3f | %.3f | %.2f / %.2f ms | %.3f / %.3f ms | %s | %s | %s | %d | %d | %d | %d | %d | %s |\n",
			r.broker, r.scenario, r.profile, r.topology, r.size, r.handlersPerEv,
			m.settledRate, m.totalDur.Seconds(), m.execDur.Seconds(), m.settleDur.Seconds(),
			float64(m.eventP50)/float64(time.Millisecond),
			float64(m.eventP95)/float64(time.Millisecond),
			m.handlerP50Ms, m.handlerP95Ms,
			formatOverlapObserved(m, strconv.Itoa(m.maxConcurrent)),
			formatOverlapObserved(m, strconv.Itoa(m.overlapInvocations)),
			formatOverlapObserved(m, strconv.FormatInt(m.overlapPairs, 10)),
			m.orderDeviations, m.failedInv, m.redisMessageReclaims,
			m.handlerRetries, m.unresolved, m.correctness)
	}

	b.WriteString("\n## Correctness\n\n")
	var failures []string
	for _, r := range results {
		if r.med.correctness != "OK" {
			failures = append(failures, fmt.Sprintf("%s/%s/%s", r.broker, r.scenario, r.workload))
		}
	}
	if doc.Complete && len(failures) == 0 {
		b.WriteString("- All planned cells report correctness `OK`: exact distinct app/handler callback counts, per-handler metrics, zero failed invocations, zero handler retries, zero DLQ entries, zero PostgreSQL DLQ rows, and confirmed source settlement.\n")
	} else {
		if len(failures) > 0 {
			b.WriteString("- Failing cells: " + strings.Join(failures, ", ") + ".\n")
		}
		b.WriteString(fmt.Sprintf("- Incomplete benchmark artifact: %d/%d planned cells completed; missing or failed cells are not counted as successful.\n",
			doc.CompletedCells, doc.ExpectedCells))
	}
	b.WriteString("- Redis message reclaims are reported per run as aggregate worker metric counts and do not alone fail an otherwise correct at-least-once workload; handler retries are collected separately for matching apps, and reclaims are not attributed to unique events.\n")
	b.WriteString("- Execution overlap is observed from handler-reported start/end intervals, and callback order variants are observations only; neither is assumed or treated as correctness failure.\n")
	seenNotes := make(map[string]bool)
	var notes []string
	for _, r := range results {
		for _, note := range r.notes {
			if note != "" && !seenNotes[note] {
				seenNotes[note] = true
				notes = append(notes, note)
			}
		}
	}
	sort.Strings(notes)
	if len(notes) > 0 {
		b.WriteString("\n## Scenario notes\n\n")
		for _, note := range notes {
			b.WriteString("- " + note + "\n")
		}
	}
	return b.String()
}

func runtimeIsolatedLatencySamples(res runtimeScenarioResult) []time.Duration {
	samples := make([]time.Duration, 0, len(res.runs))
	for _, run := range res.runs {
		samples = append(samples, run.eventP50)
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	return samples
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
			add(r.broker + "/" + r.scenario + "/" + r.workload + ": " + note)
		}
		for _, run := range r.runs {
			for _, note := range run.notes {
				add(r.broker + "/" + r.scenario + "/" + r.workload + " run " +
					strconv.Itoa(run.run) + ": " + note)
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

func formatDefinitionMap(definitions map[string]string) string {
	keys := make([]string, 0, len(definitions))
	for k := range definitions {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("`%s` (%s)", k, definitions[k]))
	}
	return strings.Join(parts, ", ")
}

func formatAvailableCPUs(v int) string {
	if v <= 0 {
		return "unavailable"
	}
	return strconv.Itoa(v)
}

func formatEnvironmentVersion(v string) string {
	if strings.TrimSpace(v) == "" {
		return "unavailable"
	}
	return v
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

func formatOverlapObserved(run runtimeRunResult, value string) string {
	if run.timingIntervals <= 0 {
		return "n/a"
	}
	return value
}

func formatLatencyTriplet(p50, p95, p99 time.Duration) string {
	return fmt.Sprintf("%.1f / %.1f / %.1f",
		float64(p50)/float64(time.Millisecond),
		float64(p95)/float64(time.Millisecond),
		float64(p99)/float64(time.Millisecond))
}
