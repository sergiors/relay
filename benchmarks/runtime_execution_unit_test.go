//go:build benchmark

package benchmarks

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"
)

func runtimeTestScenario(t *testing.T, name string) runtimeScenario {
	t.Helper()
	for _, sc := range runtimeBenchmarkScenarios() {
		if sc.name == name {
			return sc
		}
	}
	t.Fatalf("runtime benchmark scenario %q not found", name)
	return runtimeScenario{}
}

func TestRuntimeScenarioValidation(t *testing.T) {
	seenProfiles := make(map[string]bool)
	seenTopologies := make(map[string]bool)
	sameAppIOFanout := make(map[int]bool)
	crossAppIOFanout := make(map[int]bool)
	sawNodeIO := false
	unevenWaits := make(map[int]bool)
	sawUnevenCPU := false
	for _, sc := range runtimeBenchmarkScenarios() {
		if err := validateRuntimeScenario(sc); err != nil {
			t.Errorf("scenario %s: %v", sc.name, err)
		}
		seenProfiles[sc.profile] = true
		seenTopologies[sc.topology] = true
		if len(sc.apps) == 0 {
			t.Errorf("scenario %s has no apps", sc.name)
		}
		identities := runtimeScenarioInvocationCount(sc)
		if sc.profile == runtimeProfileIO && sc.topology == runtimeTopologySameApp {
			sameAppIOFanout[identities] = true
			if strings.HasPrefix(sc.runtimeID, "node") {
				sawNodeIO = true
			}
		}
		if sc.profile == runtimeProfileIO && sc.topology == runtimeTopologyCrossApp {
			crossAppIOFanout[identities] = true
		}
		for _, appSpec := range sc.apps {
			for _, handler := range appSpec.handlers {
				if strings.TrimSpace(handler.tag) == "" {
					t.Errorf("scenario %s has empty handler tag", sc.name)
				}
				if sc.profile == runtimeProfileUneven {
					if handler.work.sleepMs > 0 {
						unevenWaits[handler.work.sleepMs] = true
					}
					if handler.work.cpuIterations > 0 {
						sawUnevenCPU = true
					}
				}
				if handler.work.cpuIterations < 0 || handler.work.ioCycles < 0 || handler.work.sleepMs < 0 {
					t.Errorf("scenario %s handler %s has negative work", sc.name, handler.tag)
				}
			}
		}
	}
	for _, profile := range []string{
		runtimeProfileMinimal, runtimeProfileIO, runtimeProfileCPU,
		runtimeProfileMixed, runtimeProfileUneven,
	} {
		if !seenProfiles[profile] {
			t.Errorf("matrix does not cover profile %q", profile)
		}
	}
	for _, topology := range []string{runtimeTopologySameApp, runtimeTopologyCrossApp} {
		if !seenTopologies[topology] {
			t.Errorf("matrix does not cover topology %q", topology)
		}
	}
	for _, fanout := range []int{3, 5} {
		if !sameAppIOFanout[fanout] {
			t.Errorf("matrix does not cover %d-handler same-app I/O fanout", fanout)
		}
	}
	for _, fanout := range []int{3, 5, 10} {
		if !crossAppIOFanout[fanout] {
			t.Errorf("matrix does not cover %d-handler cross-app I/O fanout", fanout)
		}
	}
	for _, wait := range []int{10, 50, 100} {
		if !unevenWaits[wait] {
			t.Errorf("uneven profile does not cover %dms wait", wait)
		}
	}
	if !sawUnevenCPU {
		t.Error("uneven profile does not cover fixed-iteration CPU work")
	}
	if !sawNodeIO {
		t.Error("matrix does not cover a Node pure-I/O scenario")
	}
}

func TestRuntimeFixedIterationHandlers(t *testing.T) {
	cpuNode := runtimeNodeHandler("app-cpu", runtimeProfileHandlers(runtimeProfileCPU, "nodejs24.x", "cpu"))
	for _, want := range []string{
		"for (let i = 0; i < iterations; i++)",
		"workCpu(2000000);",
		"Math.imul(value, 1103515245)",
		`await send("handler.cpu"`,
	} {
		if !strings.Contains(cpuNode, want) {
			t.Errorf("Node CPU handler missing %q", want)
		}
	}
	for _, unwanted := range []string{"deadline", "hrtime.bigint() +", "Date.now()"} {
		if strings.Contains(cpuNode, unwanted) {
			t.Errorf("Node CPU handler contains time-deadline pattern %q", unwanted)
		}
	}
	cpuPython := runtimePythonHandler("app-cpu", runtimeProfileHandlers(runtimeProfileCPU, "python3.14", "cpu"))
	for _, want := range []string{
		"for _ in range(iterations):",
		"_work_cpu(20000)",
		"(value * 1103515245 + 12345) & 0x7fffffff",
	} {
		if !strings.Contains(cpuPython, want) {
			t.Errorf("Python CPU handler missing %q", want)
		}
	}
	for _, unwanted := range []string{"deadline", "time.perf_counter() +"} {
		if strings.Contains(cpuPython, unwanted) {
			t.Errorf("Python CPU handler contains time-deadline pattern %q", unwanted)
		}
	}
	mixedNode := runtimeNodeHandler("app-mixed", runtimeProfileHandlers(runtimeProfileMixed, "nodejs24.x", "mixed"))
	if !strings.Contains(mixedNode, "workCpu(1000000);") || !strings.Contains(mixedNode, "workIo(4);") {
		t.Errorf("Node mixed handler did not use fixed CPU/IO quantities")
	}
	uneven := runtimeTestScenario(t, "cross-app-uneven-python")
	var unevenSource strings.Builder
	for _, appSpec := range uneven.apps {
		unevenSource.WriteString(runtimePythonHandler("app-"+appSpec.label, appSpec.handlers))
	}
	for _, want := range []string{
		"time.sleep(0.010)", "time.sleep(0.050)", "time.sleep(0.100)",
		"_work_cpu(20000)",
	} {
		if !strings.Contains(unevenSource.String(), want) {
			t.Errorf("uneven Python handlers missing %q", want)
		}
	}
}

func TestObserveRuntimeRunPhasesRefreshesStaleSummaryAfterSettlement(t *testing.T) {
	identities := []runtimeCallbackIdentity{
		{app: "app-a", handler: "handler.main"},
	}
	sink := newRuntimeCallbackSink(2, identities)
	sink.markPublish("event-1")
	sink.markPublish("event-2")
	firstArrival := time.Now()
	secondArrival := firstArrival.Add(time.Second)
	sink.record(firstArrival, runtimeCallbackBody{
		App: "app-a", EventID: "event-1", Handler: "handler.main",
	})
	timeoutErr := errors.New("timed out waiting for callbacks")
	confirmTime := secondArrival.Add(100 * time.Millisecond)
	settlementTimeout := time.Duration(0)

	observed := observeRuntimeRunPhases(
		sink,
		func() error {
			if got := sink.completedEventCount(); got != 1 {
				t.Fatalf("completed events before settlement = %d, want 1", got)
			}
			return timeoutErr
		},
		func(timeout time.Duration) (runtimeSettlementStatus, time.Time, error) {
			settlementTimeout = timeout
			if got := sink.summary().completedEvents; got != 1 {
				t.Fatalf("summary before settlement = %d completed, want 1", got)
			}
			sink.record(secondArrival, runtimeCallbackBody{
				App: "app-a", EventID: "event-2", Handler: "handler.main",
			})
			return runtimeSettlementStatus{
				unresolved: 0, detail: "PEL=0 groupPending=0 lag=0", settled: true,
			}, confirmTime, nil
		},
	)

	if settlementTimeout != 30*time.Second {
		t.Fatalf("settlement timeout = %s, want 30s after callback timeout",
			settlementTimeout)
	}
	if observed.callbackWaitErr != timeoutErr {
		t.Fatalf("callback timeout error = %v, want preserved %v",
			observed.callbackWaitErr, timeoutErr)
	}
	if observed.summary.completedEvents != 2 ||
		observed.summary.acceptedCallbacks != 2 ||
		observed.summary.totalCallbacks != 2 {
		t.Fatalf("final summary = %+v, want 2 completed events/callbacks",
			observed.summary)
	}
	if !observed.callbackEnd.Equal(secondArrival) {
		t.Fatalf("callback end = %s, want final completion %s",
			observed.callbackEnd, secondArrival)
	}
	if !observed.confirmTime.Equal(confirmTime) {
		t.Fatalf("confirm time = %s, want %s", observed.confirmTime, confirmTime)
	}
	if observed.settleErr != nil || !observed.status.settled {
		t.Fatalf("settlement = %+v err=%v, want settled without error",
			observed.status, observed.settleErr)
	}
}

func TestRecordRuntimeRunTimingsSettledRateUsesConfirmedSettledEvents(t *testing.T) {
	const size = 500
	const total = 10 * time.Second
	phaseStart := time.Unix(0, 0)
	observed := func(unresolved int64) runtimeObservedRun {
		return runtimeObservedRun{
			summary: runtimeCallbackSummary{
				lastCompletion: phaseStart.Add(4 * time.Second),
			},
			callbackEnd: phaseStart.Add(4 * time.Second),
			status:      runtimeSettlementStatus{unresolved: unresolved},
			confirmTime: phaseStart.Add(total),
		}
	}
	cases := []struct {
		name       string
		unresolved int64
		wantRate   float64
	}{
		{name: "fully settled", unresolved: 0, wantRate: 50},
		{name: "incomplete", unresolved: 68, wantRate: 43.2},
		{name: "all unresolved", unresolved: size, wantRate: 0},
		{name: "unresolved above size", unresolved: size + 100, wantRate: 0},
		{name: "unknown unresolved", unresolved: -1, wantRate: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var result runtimeRunResult
			recordRuntimeRunTimings(
				&result, size, 1, phaseStart, time.Second, observed(tc.unresolved))
			if math.Abs(result.settledRate-tc.wantRate) > 1e-9 {
				t.Fatalf("settledRate = %v, want %v",
					result.settledRate, tc.wantRate)
			}
			if result.unresolved != tc.unresolved {
				t.Fatalf("unresolved = %d, want %d",
					result.unresolved, tc.unresolved)
			}
		})
	}
}

func TestRuntimeOverlapStats(t *testing.T) {
	interval := func(start, end float64) runtimeInvocationInterval {
		return runtimeInvocationInterval{startMs: start, endMs: end}
	}
	cases := []struct {
		name      string
		intervals []runtimeInvocationInterval
		want      runtimeOverlapStats
	}{
		{
			name:      "no valid intervals",
			intervals: []runtimeInvocationInterval{{startMs: 5, endMs: 5}, {startMs: 2, endMs: 1}},
			want:      runtimeOverlapStats{},
		},
		{
			name:      "sequential",
			intervals: []runtimeInvocationInterval{interval(0, 10), interval(10, 20), interval(25, 30)},
			want:      runtimeOverlapStats{timingIntervals: 3, maxConcurrent: 1, overlappingInvocations: 0, overlapPairs: 0},
		},
		{
			name:      "pair overlap",
			intervals: []runtimeInvocationInterval{interval(0, 10), interval(5, 15), interval(20, 30)},
			want:      runtimeOverlapStats{timingIntervals: 3, maxConcurrent: 2, overlappingInvocations: 2, overlapPairs: 1},
		},
		{
			name:      "three overlap",
			intervals: []runtimeInvocationInterval{interval(0, 10), interval(1, 9), interval(2, 8)},
			want:      runtimeOverlapStats{timingIntervals: 3, maxConcurrent: 3, overlappingInvocations: 3, overlapPairs: 3},
		},
		{
			name:      "nested and separate",
			intervals: []runtimeInvocationInterval{interval(0, 100), interval(10, 20), interval(30, 40), interval(200, 210)},
			want:      runtimeOverlapStats{timingIntervals: 4, maxConcurrent: 2, overlappingInvocations: 3, overlapPairs: 2},
		},
		{
			name:      "unsorted input",
			intervals: []runtimeInvocationInterval{interval(30, 40), interval(0, 10), interval(5, 15)},
			want:      runtimeOverlapStats{timingIntervals: 3, maxConcurrent: 2, overlappingInvocations: 2, overlapPairs: 1},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := computeRuntimeOverlapStats(tc.intervals); got != tc.want {
				t.Fatalf("computeRuntimeOverlapStats() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestRuntimeCallbackSinkIdentityAndOrderObservation(t *testing.T) {
	identities := []runtimeCallbackIdentity{
		{app: "app-a", handler: "handler.main"},
		{app: "app-b", handler: "handler.main"},
	}
	sink := newRuntimeCallbackSink(1, identities)
	sink.markPublish("event-1")
	now := time.Now()
	sink.record(now.Add(10*time.Millisecond), runtimeCallbackBody{
		App: "app-b", EventID: "event-1", Handler: "handler.main",
		WorkMs: 4, StartedAtMs: float64(now.UnixNano())/1e6 - 4,
		EndedAtMs: float64(now.UnixNano()) / 1e6,
	})
	sink.record(now.Add(20*time.Millisecond), runtimeCallbackBody{
		App: "app-a", EventID: "event-1", Handler: "handler.main",
		WorkMs: 3, StartedAtMs: float64(now.UnixNano())/1e6 - 3,
		EndedAtMs: float64(now.UnixNano()) / 1e6,
	})
	sum := sink.summary()
	if err := verifyRuntimeCallbacks(sum); err != nil {
		t.Fatalf("verifyRuntimeCallbacks() = %v, want nil (order observation must not fail)", err)
	}
	if sum.orderDeviations == 0 {
		t.Fatalf("orderDeviations = 0, want observed configured-order variant")
	}
	if sum.acceptedCallbacks != 2 || sum.completedEvents != 1 {
		t.Fatalf("accepted=%d completed=%d, want 2 and 1", sum.acceptedCallbacks, sum.completedEvents)
	}
	if len(sum.intervals) != 2 {
		t.Fatalf("intervals = %d, want 2", len(sum.intervals))
	}

	unexpected := newRuntimeCallbackSink(1, identities)
	unexpected.markPublish("event-2")
	unexpected.record(now, runtimeCallbackBody{
		App: "other-app", EventID: "event-2", Handler: "handler.main",
	})
	unexpected.record(now, runtimeCallbackBody{
		App: "app-a", EventID: "event-2", Handler: "handler.other",
	})
	sum = unexpected.summary()
	if sum.unexpectedHandlers != 2 {
		t.Fatalf("unexpectedHandlers = %d, want 2", sum.unexpectedHandlers)
	}
	if err := verifyRuntimeCallbacks(sum); err == nil {
		t.Fatal("verifyRuntimeCallbacks() = nil for incomplete events, want error")
	}
}

func TestRuntimeBenchmarkOutputResolutionAndUniqueness(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "repo")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", filepath.Join(base, "ignored-home"))
	t.Setenv(runtimeBenchmarkOutputEnv, "")
	now := time.Date(2026, 12, 23, 12, 34, 56, 0, time.UTC)
	first, err := prepareRuntimeBenchmarkOutput(root, now)
	if err != nil {
		t.Fatalf("prepare default output: %v", err)
	}
	wantDir := filepath.Join(root, "benchmarks", "artifacts", "runtime", "20261223T123456Z")
	if first.dir != wantDir || first.runID != "20261223T123456Z" {
		t.Fatalf("default output = %+v, want dir %q", first, wantDir)
	}
	if first.resultsPath != filepath.Join(wantDir, "results.json") ||
		first.summaryPath != filepath.Join(wantDir, "summary.md") {
		t.Fatalf("default artifact paths = %+v", first)
	}
	info, err := os.Stat(first.dir)
	if err != nil || !info.IsDir() {
		t.Fatalf("default run directory not created: %v", err)
	}
	if info.Mode().Perm()&0o055 != 0o055 {
		t.Fatalf("run directory permissions = %o, want usable group/other read+execute", info.Mode().Perm())
	}
	second, err := prepareRuntimeBenchmarkOutput(root, now)
	if err != nil {
		t.Fatalf("prepare second default output: %v", err)
	}
	if second.runID == first.runID || second.dir == first.dir {
		t.Fatalf("second run reused run directory: %+v vs %+v", second, first)
	}
	if second.runID != "20261223T123456Z-1" {
		t.Fatalf("second run ID = %q, want suffix -1", second.runID)
	}

	t.Setenv(runtimeBenchmarkOutputEnv, filepath.Join("custom", "artifacts"))
	relative, err := prepareRuntimeBenchmarkOutput(root, now)
	if err != nil {
		t.Fatalf("prepare relative override output: %v", err)
	}
	if !strings.HasPrefix(relative.dir, filepath.Join(root, "custom", "artifacts")+string(os.PathSeparator)) {
		t.Fatalf("relative override dir = %q, want under module root", relative.dir)
	}
	if info, err := os.Stat(relative.dir); err != nil || !info.IsDir() {
		t.Fatalf("relative override run directory not created: %v %+v", err, info)
	}
	fileOverride := filepath.Join(root, "custom", "file")
	if err := os.WriteFile(fileOverride, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv(runtimeBenchmarkOutputEnv, fileOverride)
	if _, err := prepareRuntimeBenchmarkOutput(root, now); err == nil {
		t.Fatal("file path was accepted as BENCHMARK_OUTPUT_DIR directory override")
	}
	if info, err := os.Stat(fileOverride); err != nil || info.IsDir() {
		t.Fatalf("file override altered: %v %+v", err, info)
	}

	absoluteBase := filepath.Join(base, "external")
	t.Setenv(runtimeBenchmarkOutputEnv, absoluteBase)
	absolute, err := prepareRuntimeBenchmarkOutput(root, now)
	if err != nil {
		t.Fatalf("prepare absolute override output: %v", err)
	}
	if !strings.HasPrefix(absolute.dir, absoluteBase+string(os.PathSeparator)) {
		t.Fatalf("absolute override dir = %q, want under %q", absolute.dir, absoluteBase)
	}
}

func TestRuntimeBaselineDocumentPortable(t *testing.T) {
	res := runtimeScenarioResult{
		broker: "redis", brokerVersion: "8.0.0",
		scenario: "cross-app-minimal-python", workload: runtimeWorkloadThroughput,
		profile: runtimeProfileMinimal, topology: runtimeTopologyCrossApp,
		size: 1000, workers: 1, handlersPerEv: 2,
		apps:      runtimeScenarioAppsOutput(runtimeTestScenario(t, "cross-app-minimal-python")),
		runtimeID: "python3.14", runtimeBase: "python:3.14-slim",
		runtimeVer: "Python 3.14.0",
		settings: runtimeWorkerSettings{
			maxBufferedEvents: 16, maxConcurrentInvocations: 8,
			maxConcurrentBuilds: 2, maxWarmContainers: 8, maxEventBytes: "1MiB",
		},
		runs: []runtimeRunResult{{
			broker: "redis", scenario: "cross-app-minimal-python",
			workload: runtimeWorkloadThroughput, profile: runtimeProfileMinimal,
			topology: runtimeTopologyCrossApp, size: 1000, run: 1, workers: 1,
			handlersPerEv: 2, completedEv: 1000, completedInv: 2000,
			workerCPU: 0.1, workerRSSPeak: 1024, brokerCPU: 0.2,
			brokerMemPeak: 2048, appCPU: 0.3, appMemPeak: 4096,
			appContainers: 1, failedInv: 0, unresolved: 0,
			timingIntervals: 20, maxConcurrent: 2,
			overlapInvocations: 4, overlapPairs: 5,
			settlementText: "PEL=0 groupPending=0 lag=0", correctness: "OK",
		}},
	}
	res.med = finalizeRuntimeScenario(res).med
	info := runtimeReportInfo{
		settings:        res.settings,
		versions:        map[string]string{"python3.14": "python:3.14-slim, Python 3.14.0"},
		brokers:         map[string]string{"redis": "8.0.0"},
		platform:        runtimePlatformMetadata{OS: "Linux", Kernel: "6.1", Arch: "amd64", GoVersion: "go1.27"},
		availableCPUs:   8,
		dockerVersion:   "27.0.0",
		postgresVersion: "17.0",
		source: runtimeBaselineSource{
			Head: "abc123", WorktreeFingerprint: "def456", Dirty: true,
			FingerprintMethod: runtimeSourceFingerprintMode,
		},
		appConcurrency: runtimeAppConcurrency, memoryLimit: runtimeAppMemory,
		cpusLimit: runtimeAppCPUs, pidsLimit: runtimeAppPids,
		isolatedRuns: runtimeBenchmarkIsolatedRuns,
	}
	doc := buildRuntimeBaselineDocument([]runtimeScenarioResult{res}, info, nil)
	encoded, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal results: %v", err)
	}
	text := string(encoded)
	for _, forbidden := range []string{
		"postgres://", "redis://", "nats://", "localhost", "127.0.0.1",
		"users@example.com", "CALLBACK_URL", "/Users/", "/apps/",
	} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("results JSON contains forbidden %q: %s", forbidden, text)
		}
	}
	if doc.SchemaVersion != runtimeBaselineSchemaVersion || doc.Source.Head != "abc123" {
		t.Fatalf("unexpected results metadata: %+v", doc)
	}
	if doc.Complete || doc.Status != "incomplete" || doc.CompletedCells != 1 ||
		doc.ExpectedCells != len(runtimeBenchmarkPlannedCells()) {
		t.Fatalf("unexpected completeness metadata: %+v", doc)
	}
	for _, cell := range doc.Cells {
		if cell.Status == "complete" &&
			(cell.Scenario != res.scenario || cell.Broker != res.broker ||
				cell.Workload != res.workload || cell.Size != res.size) {
			t.Fatalf("unexpected completed cell: %+v", cell)
		}
	}
	if len(doc.Results) != 1 || doc.Results[0].InvocationsPerEvent != 2 ||
		doc.Results[0].ExpectedInvocations != 2000 {
		t.Fatalf("unexpected result: %+v", doc.Results[0])
	}
	if doc.Results[0].Apps[0].Label != "app-a" ||
		doc.Results[0].Apps[1].Label != "app-b" {
		t.Fatalf("unexpected exported apps: %+v", doc.Results[0].Apps)
	}
	if got := doc.Results[0].Median.MaxConcurrent; got == nil || *got != 2 {
		t.Fatalf("median maxConcurrent = %v, want 2", got)
	}
	summary := renderRuntimeSummary([]runtimeScenarioResult{res}, info, doc)
	if !strings.Contains(summary, "# Relay event-handler execution benchmark summary") ||
		!strings.Contains(summary, "bounded representative matrix") ||
		!strings.Contains(summary, "Status: `incomplete`") {
		t.Fatalf("unexpected summary content:\n%s", summary)
	}
	if strings.Contains(summary, "All planned cells report correctness") {
		t.Fatalf("incomplete summary counted missing cells as successful:\n%s", summary)
	}
	for _, forbidden := range []string{
		"postgres://", "redis://", "nats://", "localhost", "127.0.0.1",
		"users@example.com", "CALLBACK_URL", "/Users/", "/apps/",
	} {
		if strings.Contains(summary, forbidden) {
			t.Fatalf("summary contains forbidden %q: %s", forbidden, summary)
		}
	}
	outDir := t.TempDir()
	resultsPath := filepath.Join(outDir, "results.json")
	gotResults, gotSummary, err := writeRuntimeBaselineArtifacts(resultsPath, doc, summary)
	if err != nil {
		t.Fatalf("writeRuntimeBaselineArtifacts: %v", err)
	}
	if gotResults != resultsPath || gotSummary != filepath.Join(outDir, "summary.md") {
		t.Fatalf("artifact paths = %q, %q", gotResults, gotSummary)
	}
	if err := validateRuntimeBaselineArtifacts(gotResults, gotSummary); err != nil {
		t.Fatalf("written artifacts invalid: %v", err)
	}
	if _, _, err := writeRuntimeBaselineArtifacts(filepath.Join(outDir, "empty.json"), doc, ""); err == nil {
		t.Fatal("empty summary was accepted")
	}
	if got := runtimeResultsSummaryPath(filepath.Join(outDir, "custom.json")); got != filepath.Join(outDir, "summary.md") {
		t.Fatalf("summary path = %q, want sibling summary.md", got)
	}
	if doc.Environment.AvailableCPUs == nil || *doc.Environment.AvailableCPUs != 8 ||
		doc.Environment.DockerVersion != "27.0.0" ||
		doc.Environment.PostgreSQLVersion != "17.0" {
		t.Fatalf("unexpected environment metadata: %+v", doc.Environment)
	}
	if doc.Workload.MatrixScope == "" || doc.Workload.OmittedCombinations == "" {
		t.Fatalf("missing matrix scope metadata: %+v", doc.Workload)
	}
}

func TestRuntimeSummaryDeduplicatesThroughputSizes(t *testing.T) {
	scenario := runtimeTestScenario(t, "minimal-python")
	apps := runtimeScenarioAppsOutput(scenario)
	inv := runtimeScenarioInvocationCount(scenario)
	var results []runtimeScenarioResult
	for _, broker := range []string{"redis", "nats"} {
		for _, size := range scenario.sizes {
			res := runtimeScenarioResult{
				broker: broker, scenario: scenario.name,
				workload: runtimeWorkloadThroughput, profile: scenario.profile,
				topology: scenario.topology, size: size, workers: scenario.workers,
				handlersPerEv: inv, apps: apps,
				runs: []runtimeRunResult{{
					broker: broker, scenario: scenario.name,
					workload: runtimeWorkloadThroughput, profile: scenario.profile,
					topology: scenario.topology, size: size, run: 1,
					workers: scenario.workers, handlersPerEv: inv,
					correctness: "OK",
				}},
			}
			results = append(results, finalizeRuntimeScenario(res))
		}
	}
	info := runtimeReportInfo{isolatedRuns: runtimeBenchmarkIsolatedRuns}
	doc := buildRuntimeBaselineDocument(results, info, nil)
	summary := renderRuntimeSummary(results, info, doc)
	matrixLine := ""
	for _, line := range strings.Split(summary, "\n") {
		if strings.HasPrefix(line, "| minimal-python | minimal | single |") {
			matrixLine = line
			break
		}
	}
	if matrixLine == "" {
		t.Fatalf("summary missing selected matrix row for minimal-python:\n%s", summary)
	}
	if !strings.Contains(matrixLine, "| 1000,10000 |") {
		t.Fatalf("selected matrix row throughput sizes not deduplicated: %s", matrixLine)
	}
	if strings.Contains(summary, "1000,10000,1000,10000") {
		t.Fatalf("summary repeats throughput sizes across brokers:\n%s", summary)
	}
	for _, want := range []string{
		"| redis | minimal-python |",
		"| nats | minimal-python |",
	} {
		if !strings.Contains(summary, want) {
			t.Fatalf("summary missing per-broker throughput row %q:\n%s", want, summary)
		}
	}
	if len(doc.Results) != 4 {
		t.Fatalf("results = %d, want 4", len(doc.Results))
	}
	for _, broker := range []string{"redis", "nats"} {
		for _, size := range scenario.sizes {
			found := false
			for _, r := range doc.Results {
				if r.Broker == broker && r.Events == size && r.Scenario == scenario.name {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("baseline JSON lost %s/%d result", broker, size)
			}
		}
	}
}

func TestRuntimeSourceMetadataFingerprintPortable(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("GIT_CEILING_DIRECTORIES", filepath.Dir(dir))
	if err := os.WriteFile(filepath.Join(dir, "file.txt"), []byte("one\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	portable, err := captureRuntimeSourceMetadata(dir)
	if err != nil {
		t.Fatalf("capture portable source without Git metadata: %v", err)
	}
	if portable.Head != "unavailable" {
		t.Fatalf("head = %q, want unavailable without Git metadata", portable.Head)
	}
	if portable.WorktreeFingerprint == "" {
		t.Fatal("portable source fingerprint is empty")
	}
	again, err := captureRuntimeSourceMetadata(dir)
	if err != nil {
		t.Fatalf("capture portable source again: %v", err)
	}
	if portable != again {
		t.Fatalf("source metadata not deterministic: %+v vs %+v", portable, again)
	}
	touched := time.Now().Add(2 * time.Hour)
	if err := os.Chtimes(filepath.Join(dir, "file.txt"), touched, touched); err != nil {
		t.Fatal(err)
	}
	if retimed, err := captureRuntimeSourceMetadata(dir); err != nil || retimed != portable {
		t.Fatalf("source metadata depends on file modification times: %+v vs %+v (%v)",
			retimed, portable, err)
	}
	if unchanged, _, err := runtimeSourceMetadataUnchanged(dir, portable); err != nil || !unchanged {
		t.Fatalf("unchanged check = (%t, %v), want (true, nil)", unchanged, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "file.txt"), []byte("two\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	modified, err := captureRuntimeSourceMetadata(dir)
	if err != nil {
		t.Fatalf("capture modified source: %v", err)
	}
	if modified.WorktreeFingerprint == portable.WorktreeFingerprint {
		t.Fatal("worktree fingerprint did not change after modifying source file")
	}
	if unchanged, _, err := runtimeSourceMetadataUnchanged(dir, portable); err != nil || unchanged {
		t.Fatalf("changed source unchanged check = (%t, %v), want (false, nil)", unchanged, err)
	}
	if unchanged, _, err := runtimeSourceMetadataUnchanged(dir, modified); err != nil || !unchanged {
		t.Fatalf("unchanged source check after modification = (%t, %v), want (true, nil)", unchanged, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "new.txt"), []byte("untracked\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	untracked, err := captureRuntimeSourceMetadata(dir)
	if err != nil {
		t.Fatalf("capture untracked source: %v", err)
	}
	if untracked.WorktreeFingerprint == modified.WorktreeFingerprint {
		t.Fatal("worktree fingerprint ignored legitimate untracked source file")
	}
	artifact := filepath.Join(dir, "benchmarks", "artifacts", "runtime", "run-1", "results.json")
	if err := os.MkdirAll(filepath.Dir(artifact), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(artifact, []byte("{\"status\":\"incomplete\"}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	withArtifact, err := captureRuntimeSourceMetadata(dir)
	if err != nil {
		t.Fatalf("capture source with artifact: %v", err)
	}
	if withArtifact.WorktreeFingerprint != untracked.WorktreeFingerprint {
		t.Fatal("source fingerprint changed after writing generated benchmark artifact")
	}
	gitDir := filepath.Join(dir, ".git")
	if err := os.MkdirAll(gitDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(gitDir, "metadata"), []byte("ignored\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	withGitMetadata, err := captureRuntimeSourceMetadata(dir)
	if err != nil {
		t.Fatalf("capture source with git metadata: %v", err)
	}
	if withGitMetadata.WorktreeFingerprint != withArtifact.WorktreeFingerprint {
		t.Fatal("source fingerprint changed due to repository metadata")
	}
	if err := os.Chmod(filepath.Join(dir, "file.txt"), 0o600); err != nil {
		t.Fatal(err)
	}
	remoded, err := captureRuntimeSourceMetadata(dir)
	if err != nil {
		t.Fatalf("capture source after mode change: %v", err)
	}
	if remoded.WorktreeFingerprint == withGitMetadata.WorktreeFingerprint {
		t.Fatal("source fingerprint ignored file mode change")
	}
}

func TestRuntimeSourceMetadataExcludesRelativeOverrideOutput(t *testing.T) {
	root := t.TempDir()
	t.Setenv("GIT_CEILING_DIRECTORIES", filepath.Dir(root))
	if err := os.WriteFile(
		filepath.Join(root, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv(runtimeBenchmarkOutputEnv, filepath.Join("custom", "artifacts"))
	now := time.Date(2026, 12, 23, 12, 34, 56, 0, time.UTC)
	first, err := prepareRuntimeBenchmarkOutput(root, now)
	if err != nil {
		t.Fatalf("prepare first relative override output: %v", err)
	}
	initial, err := captureRuntimeSourceMetadata(root, first.base)
	if err != nil {
		t.Fatalf("capture initial source metadata: %v", err)
	}
	doc := runtimeBaselineDocument{
		SchemaVersion: runtimeBaselineSchemaVersion,
		Benchmark:     runtimeBaselineName,
		Status:        "incomplete",
	}
	assertArtifacts := func(out runtimeBenchmarkOutput) {
		t.Helper()
		for _, path := range []string{out.resultsPath, out.summaryPath} {
			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("expected artifact %s: %v", path, err)
			}
			if !info.Mode().IsRegular() || info.Size() == 0 {
				t.Fatalf("artifact %s is not a non-empty regular file: mode=%s size=%d",
					path, info.Mode(), info.Size())
			}
		}
	}
	if _, _, err := writeRuntimeBenchmarkArtifacts(
		root, first, doc, "# summary\n"); err != nil {
		t.Fatalf("write first relative override artifacts: %v", err)
	}
	assertArtifacts(first)
	second, err := prepareRuntimeBenchmarkOutput(root, now.Add(time.Second))
	if err != nil {
		t.Fatalf("prepare second relative override output: %v", err)
	}
	if second.base != first.base || second.dir == first.dir {
		t.Fatalf("sequential output = base %q dir %q, want same base %q with a new run dir (first %q)",
			second.base, second.dir, first.base, first.dir)
	}
	if _, _, err := writeRuntimeBenchmarkArtifacts(
		root, second, doc, "# summary\n"); err != nil {
		t.Fatalf("write second relative override artifacts: %v", err)
	}
	assertArtifacts(second)
	after, err := captureRuntimeSourceMetadata(root, second.base)
	if err != nil {
		t.Fatalf("capture source metadata after second run artifacts: %v", err)
	}
	if after.WorktreeFingerprint != initial.WorktreeFingerprint {
		t.Fatal("source fingerprint changed after writing sequential in-tree override artifacts")
	}
	dirOnly, err := captureRuntimeSourceMetadata(root, first.dir)
	if err != nil {
		t.Fatalf("capture source metadata with run-directory-only exclusion: %v", err)
	}
	if dirOnly.WorktreeFingerprint == initial.WorktreeFingerprint {
		t.Fatal("source fingerprint unchanged with only the current run directory excluded; configured output base exclusion is not proven")
	}
	if unchanged, _, err := runtimeSourceMetadataUnchanged(
		root, initial, second.base); err != nil || !unchanged {
		t.Fatalf("unchanged check after override artifacts = (%t, %v), want (true, nil)",
			unchanged, err)
	}
	if err := os.WriteFile(filepath.Join(root, "main.go"),
		[]byte("package main\n\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if unchanged, _, err := runtimeSourceMetadataUnchanged(
		root, initial, second.base); err != nil || unchanged {
		t.Fatalf("source-change check = (%t, %v), want (false, nil)",
			unchanged, err)
	}
}

func TestRuntimeSourceStatusFilterExcludesArtifacts(t *testing.T) {
	for _, tc := range []struct {
		path string
		want bool
	}{
		{"benchmarks/artifacts", true},
		{"benchmarks/artifacts/runtime/run/results.json", true},
		{"./benchmarks/artifacts/runtime/run/summary.md", true},
		{"benchmarks/artifactsother/results.json", false},
		{"benchmarks/artifact/results.json", false},
		{"docs/benchmarks/artifacts/results.json", false},
		{"main.go", false},
	} {
		if got := runtimeArtifactSourcePath(tc.path); got != tc.want {
			t.Errorf("runtimeArtifactSourcePath(%q) = %t, want %t", tc.path, got, tc.want)
		}
	}
	for _, tc := range []struct {
		name   string
		status string
		want   string
	}{
		{
			name: "plain entries keep source and drop artifacts",
			status: " M main.go\x00?? notes.txt\x00A  docs/new.md\x00" +
				"?? benchmarks/artifacts/runtime/run/results.json\x00" +
				" M benchmarks/artifacts/runtime/run/summary.md\x00",
			want: " M main.go\x00?? notes.txt\x00A  docs/new.md\x00",
		},
		{
			name:   "degenerate porcelain entries are ignored",
			status: " M main.go\x00M\x00??\x00\x00",
			want:   " M main.go\x00",
		},
		{
			name:   "source rename pair is preserved in order",
			status: "R  docs/renamed.md\x00docs/original.md\x00",
			want:   "R  docs/renamed.md\x00docs/original.md\x00",
		},
		{
			name: "rename into the artifact subtree is dropped whole",
			status: "R  benchmarks/artifacts/runtime/moved.md\x00" +
				"docs/original.md\x00",
			want: "",
		},
		{
			name: "rename from an artifact consumes the original entry",
			status: "R  docs/from-artifact.md\x00" +
				"benchmarks/artifacts/runtime/old.md\x00",
			want: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := runtimeFilterSourceStatus([]byte(tc.status))
			if string(got) != tc.want {
				t.Fatalf("runtimeFilterSourceStatus() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRuntimeBenchmarkOutputWhitespaceOverrideDefaults(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "repo")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", filepath.Join(base, "ignored-home"))
	t.Setenv(runtimeBenchmarkOutputEnv, " \t ")
	now := time.Date(2026, 12, 23, 12, 34, 56, 0, time.UTC)
	out, err := prepareRuntimeBenchmarkOutput(root, now)
	if err != nil {
		t.Fatalf("prepare whitespace override output: %v", err)
	}
	wantBase := filepath.Join(root, "benchmarks", "artifacts", "runtime") + string(os.PathSeparator)
	if !strings.HasPrefix(out.dir, wantBase) {
		t.Fatalf("whitespace override dir = %q, want default base under %q", out.dir, wantBase)
	}
	if !strings.HasPrefix(out.resultsPath, out.dir+string(os.PathSeparator)) ||
		!strings.HasPrefix(out.summaryPath, out.dir+string(os.PathSeparator)) {
		t.Fatalf("artifact paths escape run directory: %+v", out)
	}
	if info, err := os.Stat(out.dir); err != nil || !info.IsDir() {
		t.Fatalf("default run directory not created: %v", err)
	}
}

func TestRuntimeRootRequirement(t *testing.T) {
	if err := requireRuntimeBenchmarkRoot(0); err != nil {
		t.Fatalf("root rejected: %v", err)
	}
	err := requireRuntimeBenchmarkRoot(1000)
	if err == nil {
		t.Fatal("non-root was accepted")
	}
	for _, want := range []string{
		"root", "effective UID 0", "mount --make-rprivate /", "private tmpfs",
		"/run/relay", "make ci-local-benchmark-runtime",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("root requirement error missing %q: %v", want, err)
		}
	}
}

func TestRuntimeWritableBenchmarkDirectories(t *testing.T) {
	base := t.TempDir()
	appsDir := filepath.Join(base, "apps")
	socketDir := filepath.Join(base, "run", "relay")
	if err := requireWritableRuntimeBenchmarkDirectories(appsDir, socketDir); err != nil {
		t.Fatalf("writable directories rejected: %v", err)
	}
	for _, dir := range []string{appsDir, socketDir} {
		info, err := os.Stat(dir)
		if err != nil || !info.IsDir() {
			t.Fatalf("directory %s not prepared: %v", dir, err)
		}
	}
	entries, err := os.ReadDir(appsDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("write probe was not removed from %s: %v", appsDir, entries)
	}

	blocker := filepath.Join(base, "blocker")
	if err := os.WriteFile(blocker, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	blocked := filepath.Join(blocker, "child")
	err = requireWritableRuntimeBenchmarkDirectories(blocked)
	if err == nil {
		t.Fatal("non-directory path was accepted as a writable benchmark directory")
	}
	if !strings.Contains(err.Error(), blocked) ||
		!strings.Contains(err.Error(), "writable fixed directory") {
		t.Fatalf("non-directory error is not actionable: %v", err)
	}
}

func TestRuntimeArtifactOwnershipAndModes(t *testing.T) {
	root := t.TempDir()
	t.Setenv(runtimeBenchmarkOutputEnv, "")
	output, err := prepareRuntimeBenchmarkOutput(
		root, time.Date(2026, 12, 23, 12, 34, 56, 0, time.UTC))
	if err != nil {
		t.Fatalf("prepare output: %v", err)
	}
	unrelatedDir := filepath.Join(root, "benchmarks", "artifacts", "runtime", "unrelated")
	if err := os.MkdirAll(unrelatedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	unrelatedFile := filepath.Join(unrelatedDir, "keep.txt")
	if err := os.WriteFile(unrelatedFile, []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	doc := runtimeBaselineDocument{
		SchemaVersion: runtimeBaselineSchemaVersion,
		Benchmark:     runtimeBaselineName,
		Status:        "incomplete",
	}
	resultsPath, summaryPath, err := writeRuntimeBenchmarkArtifacts(
		root, output, doc, "# summary\n")
	if err != nil {
		t.Fatalf("write artifacts: %v", err)
	}
	for _, path := range []string{resultsPath, summaryPath} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o644 {
			t.Fatalf("%s mode = %o, want 644", path, info.Mode().Perm())
		}
	}
	dirInfo, err := os.Stat(output.dir)
	if err != nil {
		t.Fatal(err)
	}
	if dirInfo.Mode().Perm() != 0o755 {
		t.Fatalf("run dir mode = %o, want 755", dirInfo.Mode().Perm())
	}
	baseInfo, err := os.Stat(output.base)
	if err != nil {
		t.Fatal(err)
	}
	if baseInfo.Mode().Perm() != 0o755 {
		t.Fatalf("default artifact base mode = %o, want 755", baseInfo.Mode().Perm())
	}
	rootInfo, err := os.Stat(root)
	if err != nil {
		t.Fatal(err)
	}
	rootStat, rootOK := rootInfo.Sys().(*syscall.Stat_t)
	if !rootOK {
		t.Skip("platform does not expose Unix ownership metadata")
	}
	for _, path := range []string{output.base, output.dir, resultsPath, summaryPath} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			continue
		}
		if stat.Uid != rootStat.Uid || stat.Gid != rootStat.Gid {
			t.Fatalf("%s owner = %d:%d, want module-root owner %d:%d",
				path, stat.Uid, stat.Gid, rootStat.Uid, rootStat.Gid)
		}
	}
	for path, wantMode := range map[string]os.FileMode{
		unrelatedDir:  0o700,
		unrelatedFile: 0o600,
	} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != wantMode {
			t.Fatalf("unrelated %s mode = %o, want %o",
				path, info.Mode().Perm(), wantMode)
		}
	}
	if err := os.RemoveAll(output.dir); err != nil {
		t.Fatalf("remove completed run output: %v", err)
	}
	if _, err := os.Stat(unrelatedFile); err != nil {
		t.Fatalf("removing run output touched unrelated artifact: %v", err)
	}
}

func TestRuntimeDefaultArtifactBaseModePreserved(t *testing.T) {
	root := t.TempDir()
	t.Setenv(runtimeBenchmarkOutputEnv, "")
	base := filepath.Join(root, "benchmarks", "artifacts", "runtime")
	if err := os.MkdirAll(base, 0o775); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(base, 0o775); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(base)
	if err != nil {
		t.Fatal(err)
	}
	output, err := prepareRuntimeBenchmarkOutput(
		root, time.Date(2026, 12, 23, 12, 34, 56, 0, time.UTC))
	if err != nil {
		t.Fatalf("prepare output: %v", err)
	}
	if !output.defaultBase || output.base != base {
		t.Fatalf("default output metadata = %+v", output)
	}
	doc := runtimeBaselineDocument{
		SchemaVersion: runtimeBaselineSchemaVersion,
		Benchmark:     runtimeBaselineName,
		Status:        "incomplete",
	}
	resultsPath, summaryPath, err := writeRuntimeBenchmarkArtifacts(
		root, output, doc, "# summary\n")
	if err != nil {
		t.Fatalf("write artifacts: %v", err)
	}
	after, err := os.Stat(base)
	if err != nil {
		t.Fatal(err)
	}
	if after.Mode().Perm() != before.Mode().Perm() {
		t.Fatalf("default artifact base mode changed from %o to %o",
			before.Mode().Perm(), after.Mode().Perm())
	}
	dirInfo, err := os.Stat(output.dir)
	if err != nil {
		t.Fatal(err)
	}
	if dirInfo.Mode().Perm() != 0o755 {
		t.Fatalf("run dir mode = %o, want 755", dirInfo.Mode().Perm())
	}
	for _, path := range []string{resultsPath, summaryPath} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o644 {
			t.Fatalf("%s mode = %o, want 644", path, info.Mode().Perm())
		}
	}
}

func TestRuntimeOverrideArtifactBaseOwnerPreserved(t *testing.T) {
	root := t.TempDir()
	overrideBase := filepath.Join(root, "existing", "artifacts")
	if err := os.MkdirAll(overrideBase, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv(runtimeBenchmarkOutputEnv, overrideBase)
	output, err := prepareRuntimeBenchmarkOutput(
		root, time.Date(2026, 12, 23, 12, 34, 56, 0, time.UTC))
	if err != nil {
		t.Fatalf("prepare override output: %v", err)
	}
	if output.defaultBase || output.base != overrideBase {
		t.Fatalf("override output metadata = %+v", output)
	}
	before, err := os.Stat(overrideBase)
	if err != nil {
		t.Fatal(err)
	}
	doc := runtimeBaselineDocument{
		SchemaVersion: runtimeBaselineSchemaVersion,
		Benchmark:     runtimeBaselineName,
		Status:        "incomplete",
	}
	if _, _, err := writeRuntimeBenchmarkArtifacts(
		root, output, doc, "# summary\n"); err != nil {
		t.Fatalf("write override artifacts: %v", err)
	}
	after, err := os.Stat(overrideBase)
	if err != nil {
		t.Fatal(err)
	}
	if after.Mode().Perm() != before.Mode().Perm() {
		t.Fatalf("override base mode changed from %o to %o",
			before.Mode().Perm(), after.Mode().Perm())
	}
	runInfo, err := os.Stat(output.dir)
	if err != nil {
		t.Fatal(err)
	}
	if runInfo.Mode().Perm() != 0o755 {
		t.Fatalf("run dir mode = %o, want 755", runInfo.Mode().Perm())
	}
	if err := os.RemoveAll(output.dir); err != nil {
		t.Fatalf("remove override run output: %v", err)
	}
}

func TestRuntimeFailureDiagnosticSanitized(t *testing.T) {
	apps := []runtimeAppFixture{{
		spec: runtimeAppSpec{label: "app-a"},
		name: "benchsec-app-a-abc123",
	}}
	message := runtimeSanitizeFailureMessage(
		"settlement not confirmed: PEL=12 lag=3 pending=4 "+
			"handler benchsec-app-a-abc123/handler.main failed "+
			"GET nats://user:secret@example.test:4222 event run000042-000007",
		apps,
	)
	for _, forbidden := range []string{
		"benchsec-app-a-abc123", "nats://", "user:secret", "run000042-000007",
	} {
		if strings.Contains(message, forbidden) {
			t.Fatalf("sanitized failure contains %q: %s", forbidden, message)
		}
	}
	for _, want := range []string{"PEL=12", "lag=3", "pending=4", "<uri>", "<event>", "app:app-a"} {
		if !strings.Contains(message, want) {
			t.Fatalf("sanitized failure lost diagnostic %q: %s", want, message)
		}
	}
}

func TestRuntimeFailureDiagnosticUTF8SafeTruncation(t *testing.T) {
	message := runtimeSanitizeFailureMessage("a"+strings.Repeat("é", 600), nil)
	if len(message) > 1024 {
		t.Fatalf("sanitized length = %d, want <= 1024", len(message))
	}
	if !utf8.ValidString(message) || strings.ContainsRune(message, utf8.RuneError) {
		t.Fatalf("sanitized message is not valid UTF-8: %q", message)
	}
	var decoded string
	data, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded != message {
		t.Fatalf("sanitized message changed across JSON round trip")
	}

	invalid := runtimeSanitizeFailureMessage("bad \xff byte", nil)
	if !utf8.ValidString(invalid) {
		t.Fatalf("invalid input produced invalid UTF-8: %q", invalid)
	}
}

func TestRuntimeIncompleteArtifactAndSelectedSubRun(t *testing.T) {
	planned := runtimeBenchmarkPlannedCells()
	if len(planned) < 2 {
		t.Fatalf("planned cells = %d, want full matrix", len(planned))
	}
	selected := planned[0]
	if selected.subtestName() != "redis_isolated" {
		t.Fatalf("first subtest = %q, want redis_isolated", selected.subtestName())
	}
	if got := (runtimeBenchmarkCell{
		scenario: "same-app-io-3-node", broker: "redis",
		workload: runtimeWorkloadThroughput, size: 500,
	}).subtestName(); got != "redis_throughput_500" {
		t.Fatalf("throughput subtest = %q, want redis_throughput_500", got)
	}
	info := runtimeReportInfo{isolatedRuns: runtimeBenchmarkIsolatedRuns}
	selectedResult := runtimeScenarioResult{
		broker: selected.broker, scenario: selected.scenario,
		workload: selected.workload, profile: runtimeProfileMinimal,
		topology: runtimeTopologySingle, size: selected.size, workers: 1,
		handlersPerEv: 1, apps: runtimeScenarioAppsOutput(runtimeTestScenario(t, selected.scenario)),
		runs: []runtimeRunResult{{
			broker: selected.broker, scenario: selected.scenario,
			workload: selected.workload, profile: runtimeProfileMinimal,
			topology: runtimeTopologySingle, size: selected.size, run: 1,
			workers: 1, handlersPerEv: 1, completedEv: 1, completedInv: 1,
			correctness: "OK",
		}},
	}
	selectedResult = finalizeRuntimeScenario(selectedResult)
	doc := buildRuntimeBaselineDocument([]runtimeScenarioResult{selectedResult}, info, nil)
	if doc.Complete || doc.Status != "incomplete" {
		t.Fatalf("selected sub-run doc status = %q complete=%t, want incomplete",
			doc.Status, doc.Complete)
	}
	if doc.CompletedCells != 1 || doc.ExpectedCells != len(planned) {
		t.Fatalf("selected sub-run completed=%d/%d, want 1/%d",
			doc.CompletedCells, doc.ExpectedCells, len(planned))
	}
	for _, cell := range doc.Cells {
		if cell.Scenario == selected.scenario && cell.Broker == selected.broker &&
			cell.Workload == selected.workload && cell.Size == selected.size {
			if cell.Status != "complete" {
				t.Fatalf("selected cell status = %q, want complete", cell.Status)
			}
		} else if cell.Status == "complete" {
			t.Fatalf("unselected cell counted successful: %+v", cell)
		}
	}
	summary := renderRuntimeSummary([]runtimeScenarioResult{selectedResult}, info, doc)
	if !strings.Contains(summary, "Status: `incomplete`") ||
		strings.Contains(summary, "All planned cells report correctness") {
		t.Fatalf("selected sub-run summary misreported completeness:\n%s", summary)
	}

	failedCell := planned[1]
	failures := []runtimeBaselineFailure{{
		Scenario: failedCell.scenario, Broker: failedCell.broker,
		Workload: failedCell.workload, Size: failedCell.size,
		Stage: "cell", Error: "timed out waiting for callbacks",
	}}
	failedDoc := buildRuntimeBaselineDocument([]runtimeScenarioResult{selectedResult}, info, failures)
	if failedDoc.Complete || failedDoc.Status != "incomplete" {
		t.Fatalf("failed doc status = %q complete=%t", failedDoc.Status, failedDoc.Complete)
	}
	failedStatus := ""
	for _, cell := range failedDoc.Cells {
		if cell.Scenario == failedCell.scenario && cell.Broker == failedCell.broker &&
			cell.Workload == failedCell.workload && cell.Size == failedCell.size {
			failedStatus = cell.Status
		}
	}
	if failedStatus != "failed" {
		t.Fatalf("failed cell status = %q, want failed", failedStatus)
	}

	// A cell that aborts via t.Fatal returns no result and no error, but must
	// still be recorded as a failed cell and keep the artifact incomplete.
	fatalState := &runtimeBenchmarkRunState{}
	abortedCell := planned[2]
	recordRuntimeCellOutcome(
		fatalState, abortedCell, nil, true, false, runtimeScenarioResult{}, nil)
	if len(fatalState.failures) != 1 {
		t.Fatalf("fatal-abort failures = %d, want 1", len(fatalState.failures))
	}
	fatalFailure := fatalState.failures[0]
	if fatalFailure.Scenario != abortedCell.scenario ||
		fatalFailure.Broker != abortedCell.broker ||
		fatalFailure.Workload != abortedCell.workload ||
		fatalFailure.Size != abortedCell.size {
		t.Fatalf("fatal-abort failure cell = %+v, want %+v", fatalFailure, abortedCell)
	}
	if fatalFailure.Error == "" {
		t.Fatal("fatal-abort failure has no diagnostic error")
	}
	fatalDoc := buildRuntimeBaselineDocument(fatalState.results, info, fatalState.failures)
	if fatalDoc.Complete || fatalDoc.Status != "incomplete" {
		t.Fatalf("fatal-abort doc status = %q complete=%t", fatalDoc.Status, fatalDoc.Complete)
	}
	abortedStatus := ""
	for _, cell := range fatalDoc.Cells {
		if cell.Scenario == abortedCell.scenario && cell.Broker == abortedCell.broker &&
			cell.Workload == abortedCell.workload && cell.Size == abortedCell.size {
			abortedStatus = cell.Status
		}
	}
	if abortedStatus != "failed" {
		t.Fatalf("fatal-abort cell status = %q, want failed", abortedStatus)
	}

	// Unselected cells are not recorded and remain missing, never successful.
	unselectedState := &runtimeBenchmarkRunState{}
	recordRuntimeCellOutcome(
		unselectedState, abortedCell, nil, false, true, runtimeScenarioResult{}, nil)
	if len(unselectedState.failures) != 0 || len(unselectedState.results) != 0 {
		t.Fatalf("unselected cell changed state: %+v", unselectedState)
	}
	outDir := t.TempDir()
	resultsPath := filepath.Join(outDir, "results.json")
	summaryPath := filepath.Join(outDir, "summary.md")
	if _, _, err := writeRuntimeBaselineArtifacts(
		resultsPath, failedDoc, renderRuntimeSummary([]runtimeScenarioResult{selectedResult}, info, failedDoc),
	); err != nil {
		t.Fatalf("write incomplete artifacts: %v", err)
	}
	data, err := os.ReadFile(resultsPath)
	if err != nil {
		t.Fatal(err)
	}
	var decoded runtimeBaselineDocument
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("decode incomplete results: %v", err)
	}
	if decoded.Complete || decoded.Status != "incomplete" || len(decoded.Failures) != 1 {
		t.Fatalf("incomplete artifact metadata = %+v", decoded)
	}
	summaryBytes, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(summaryBytes), "Failure") ||
		strings.Contains(string(summaryBytes), "All planned cells report correctness") {
		t.Fatalf("incomplete summary missing failure/status:\n%s", summaryBytes)
	}
	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".runtime-results-") {
			t.Fatalf("leftover temporary artifact %s after atomic write", entry.Name())
		}
	}
}

func runtimeUnitCellResult(
	t *testing.T, cell runtimeBenchmarkCell, correctness string,
) runtimeScenarioResult {
	t.Helper()
	sc := runtimeTestScenario(t, cell.scenario)
	invocations := runtimeScenarioInvocationCount(sc)
	res := runtimeScenarioResult{
		broker: cell.broker, scenario: cell.scenario,
		workload: cell.workload, profile: sc.profile, topology: sc.topology,
		size: cell.size, workers: sc.workers, handlersPerEv: invocations,
		apps: runtimeScenarioAppsOutput(sc),
		runs: []runtimeRunResult{{
			broker: cell.broker, scenario: cell.scenario,
			workload: cell.workload, profile: sc.profile, topology: sc.topology,
			size: cell.size, run: 1, workers: sc.workers,
			handlersPerEv: invocations, completedEv: cell.size,
			completedInv: cell.size * invocations, correctness: correctness,
		}},
	}
	return finalizeRuntimeScenario(res)
}

func TestRuntimeBaselineDocumentCompletenessTransitions(t *testing.T) {
	planned := runtimeBenchmarkPlannedCells()
	results := make([]runtimeScenarioResult, 0, len(planned))
	for _, cell := range planned {
		results = append(results, runtimeUnitCellResult(t, cell, "OK"))
	}
	info := runtimeReportInfo{isolatedRuns: runtimeBenchmarkIsolatedRuns}

	completeDoc := buildRuntimeBaselineDocument(results, info, nil)
	if !completeDoc.Complete || completeDoc.Status != "complete" ||
		completeDoc.CompletedCells != len(planned) ||
		completeDoc.ExpectedCells != len(planned) ||
		len(completeDoc.Failures) != 0 {
		t.Fatalf("complete doc metadata: status=%q complete=%t completed=%d expected=%d failures=%d",
			completeDoc.Status, completeDoc.Complete, completeDoc.CompletedCells,
			completeDoc.ExpectedCells, len(completeDoc.Failures))
	}
	for _, cell := range completeDoc.Cells {
		if cell.Status != "complete" || cell.Subtest == "" {
			t.Fatalf("complete doc cell = %+v, want complete with subtest", cell)
		}
	}
	completeSummary := renderRuntimeSummary(results, info, completeDoc)
	if !strings.Contains(completeSummary, "Status: `complete`") ||
		!strings.Contains(completeSummary, "All planned cells report correctness `OK`") ||
		strings.Contains(completeSummary, "`incomplete`") {
		t.Fatalf("unexpected complete summary:\n%s", completeSummary)
	}

	// A recorded result whose correctness is not OK marks its cell failed
	// even without a failure entry.
	failedResults := append([]runtimeScenarioResult(nil), results...)
	failedCell := planned[0]
	failedResults[0] = runtimeUnitCellResult(t, failedCell, "FAIL")
	failedDoc := buildRuntimeBaselineDocument(failedResults, info, nil)
	if failedDoc.Complete || failedDoc.Status != "incomplete" ||
		failedDoc.CompletedCells != len(planned)-1 || len(failedDoc.Failures) != 0 {
		t.Fatalf("failing-result doc metadata: status=%q complete=%t completed=%d failures=%d",
			failedDoc.Status, failedDoc.Complete, failedDoc.CompletedCells, len(failedDoc.Failures))
	}
	for _, cell := range failedDoc.Cells {
		matches := cell.Scenario == failedCell.scenario && cell.Broker == failedCell.broker &&
			cell.Workload == failedCell.workload && cell.Size == failedCell.size
		if matches && cell.Status != "failed" {
			t.Fatalf("failing-result cell status = %q, want failed", cell.Status)
		}
		if !matches && cell.Status != "complete" {
			t.Fatalf("failing-result disturbed cell %+v status %q", cell, cell.Status)
		}
	}
	failedSummary := renderRuntimeSummary(failedResults, info, failedDoc)
	for _, want := range []string{
		"Status: `incomplete`",
		"Failing cells: " + failedCell.broker + "/" + failedCell.scenario + "/" + failedCell.workload,
		"Incomplete benchmark artifact",
	} {
		if !strings.Contains(failedSummary, want) {
			t.Fatalf("failing-result summary missing %q:\n%s", want, failedSummary)
		}
	}

	// A stage-level failure blocks completeness without failing any cell.
	stageDoc := buildRuntimeBaselineDocument(results, info, []runtimeBaselineFailure{{
		Stage: "environment", Error: "missing TEST_REDIS_URI",
	}})
	if stageDoc.Complete || stageDoc.Status != "incomplete" ||
		stageDoc.CompletedCells != len(planned) || len(stageDoc.Failures) != 1 {
		t.Fatalf("stage-failure doc metadata: status=%q complete=%t completed=%d failures=%d",
			stageDoc.Status, stageDoc.Complete, stageDoc.CompletedCells, len(stageDoc.Failures))
	}
	for _, cell := range stageDoc.Cells {
		if cell.Status != "complete" {
			t.Fatalf("stage failure marked cell %+v as %q", cell, cell.Status)
		}
	}
	stageSummary := renderRuntimeSummary(results, info, stageDoc)
	for _, want := range []string{
		fmt.Sprintf("(%d/%d planned cells completed; 1 failure(s))",
			len(planned), len(planned)),
		"Failure [environment]: missing TEST_REDIS_URI",
	} {
		if !strings.Contains(stageSummary, want) {
			t.Fatalf("stage-failure summary missing %q:\n%s", want, stageSummary)
		}
	}
}

func TestRuntimeCellOutcomeRecording(t *testing.T) {
	cell := runtimeBenchmarkCell{
		scenario: "minimal-python", broker: "redis",
		workload: runtimeWorkloadIsolated, size: 1,
	}
	apps := []runtimeAppFixture{{
		spec: runtimeAppSpec{label: "app"},
		name: "benchpy-app-abc123",
	}}

	passedState := &runtimeBenchmarkRunState{}
	passedResult := runtimeUnitCellResult(t, cell, "OK")
	recordRuntimeCellOutcome(passedState, cell, apps, true, true, passedResult, nil)
	if len(passedState.results) != 1 || len(passedState.failures) != 0 {
		t.Fatalf("passed outcome state = %+v, want one result and no failures", passedState)
	}

	failedState := &runtimeBenchmarkRunState{}
	partial := runtimeUnitCellResult(t, cell, "FAIL")
	recordRuntimeCellOutcome(failedState, cell, apps, true, false, partial,
		errors.New("handler benchpy-app-abc123/single failed"))
	if len(failedState.results) != 1 || failedState.results[0].med.correctness != "FAIL" {
		t.Fatalf("failed outcome results = %+v, want finalized FAIL result", failedState.results)
	}
	if len(failedState.failures) != 1 {
		t.Fatalf("failed outcome failures = %d, want 1", len(failedState.failures))
	}
	failure := failedState.failures[0]
	if failure.Stage != "cell" || failure.Scenario != cell.scenario ||
		failure.Broker != cell.broker || failure.Workload != cell.workload ||
		failure.Size != cell.size {
		t.Fatalf("failed outcome failure = %+v, want cell %s", failure, cell.key())
	}
	if strings.Contains(failure.Error, "benchpy-app-abc123") ||
		!strings.Contains(failure.Error, "app:app") {
		t.Fatalf("failed outcome error not sanitized: %q", failure.Error)
	}

	earlyState := &runtimeBenchmarkRunState{}
	recordRuntimeCellOutcome(earlyState, cell, apps, true, false,
		runtimeScenarioResult{}, errors.New("open persistence probe: refused"))
	if len(earlyState.results) != 0 || len(earlyState.failures) != 1 ||
		earlyState.failures[0].Error == "" {
		t.Fatalf("early-failure state = %+v, want one failure and no results", earlyState)
	}
}

func TestRuntimePlannedCellSubtestNamesSelectorSafe(t *testing.T) {
	selector := regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)
	scenarioNames := make(map[string]bool)
	for _, sc := range runtimeBenchmarkScenarios() {
		if !selector.MatchString(sc.name) {
			t.Errorf("scenario name %q is not -run selector safe", sc.name)
		}
		if scenarioNames[sc.name] {
			t.Errorf("duplicate scenario subtest name %q", sc.name)
		}
		scenarioNames[sc.name] = true
	}
	perScenario := make(map[string]map[string]int)
	for _, cell := range runtimeBenchmarkPlannedCells() {
		if !scenarioNames[cell.scenario] {
			t.Errorf("planned cell references unknown scenario %q", cell.scenario)
			continue
		}
		name := cell.subtestName()
		if !selector.MatchString(name) {
			t.Errorf("cell subtest %q for %s is not -run selector safe", name, cell.key())
		}
		if perScenario[cell.scenario] == nil {
			perScenario[cell.scenario] = make(map[string]int)
		}
		perScenario[cell.scenario][name]++
	}
	for scenario, names := range perScenario {
		for name, count := range names {
			if count > 1 {
				t.Errorf("scenario %s repeats subtest name %q %d times; -run selection would be ambiguous",
					scenario, name, count)
			}
		}
	}
	for _, broker := range []string{"redis", "nats"} {
		want := broker + "_" + runtimeWorkloadIsolated
		if perScenario["minimal-python"][want] == 0 {
			t.Errorf("minimal-python missing selectable subtest %q", want)
		}
	}
}

// runtimeSelectionHarnessEnv carries the evidence directory into the
// re-executed test binary of TestRuntimeSelectedSubtestRunSelection.
const runtimeSelectionHarnessEnv = "RELAY_RUNTIME_BENCHMARK_SELECTION_DIR"

type runtimeCellSelectionEvidence struct {
	Executed      []string                `json:"executed"`
	StateResults  int                     `json:"stateResults"`
	StateFailures int                     `json:"stateFailures"`
	Document      runtimeBaselineDocument `json:"document"`
}

// TestRuntimeCellSelectionHarness runs only as the child process of
// TestRuntimeSelectedSubtestRunSelection, which narrows it with -test.run.
func TestRuntimeCellSelectionHarness(t *testing.T) {
	evidenceDir := os.Getenv(runtimeSelectionHarnessEnv)
	if evidenceDir == "" {
		t.Skip("child-process harness for TestRuntimeSelectedSubtestRunSelection")
	}
	sc := runtimeTestScenario(t, "minimal-python")
	cells := []runtimeBenchmarkCell{
		{scenario: sc.name, broker: "redis", workload: runtimeWorkloadIsolated, size: 1},
		{scenario: sc.name, broker: "redis", workload: runtimeWorkloadThroughput, size: 1000},
	}
	state := &runtimeBenchmarkRunState{}
	var executed []string
	t.Run(sc.name, func(t *testing.T) {
		for _, cell := range cells {
			cell := cell
			runRuntimeBenchmarkCell(t, state, cell, nil,
				func(t *testing.T) (runtimeScenarioResult, error) {
					executed = append(executed, cell.key())
					return runtimeUnitCellResult(t, cell, "OK"), nil
				})
		}
	})
	info := runtimeReportInfo{isolatedRuns: runtimeBenchmarkIsolatedRuns}
	evidence := runtimeCellSelectionEvidence{
		Executed:      executed,
		StateResults:  len(state.results),
		StateFailures: len(state.failures),
		Document:      buildRuntimeBaselineDocument(state.results, info, state.failures),
	}
	data, err := json.Marshal(evidence)
	if err != nil {
		t.Fatalf("marshal selection evidence: %v", err)
	}
	if err := os.WriteFile(filepath.Join(evidenceDir, "evidence.json"), data, 0o644); err != nil {
		t.Fatalf("write selection evidence: %v", err)
	}
}

func TestRuntimeSelectedSubtestRunSelection(t *testing.T) {
	evidenceDir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0],
		"-test.run=^TestRuntimeCellSelectionHarness$/^minimal-python$/^redis_isolated$",
		"-test.v", "-test.timeout=2m")
	cmd.Env = append(os.Environ(), runtimeSelectionHarnessEnv+"="+evidenceDir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("selected subtest child run failed: %v\n%s", err, out)
	}
	text := string(out)
	if !strings.Contains(text, "/minimal-python/redis_isolated") {
		t.Fatalf("selected cell did not run:\n%s", text)
	}
	if strings.Contains(text, "redis_throughput_1000") {
		t.Fatalf("unselected cell ran under -run filter:\n%s", text)
	}
	data, err := os.ReadFile(filepath.Join(evidenceDir, "evidence.json"))
	if err != nil {
		t.Fatalf("read selection evidence: %v\n%s", err, out)
	}
	var evidence runtimeCellSelectionEvidence
	if err := json.Unmarshal(data, &evidence); err != nil {
		t.Fatalf("decode selection evidence: %v", err)
	}
	if len(evidence.Executed) != 1 ||
		evidence.Executed[0] != "minimal-python/redis/isolated/1" {
		t.Fatalf("executed cells = %v, want [minimal-python/redis/isolated/1]", evidence.Executed)
	}
	if evidence.StateResults != 1 || evidence.StateFailures != 0 {
		t.Fatalf("child state = %d results, %d failures; want 1 and 0",
			evidence.StateResults, evidence.StateFailures)
	}
	doc := evidence.Document
	if doc.Complete || doc.Status != "incomplete" ||
		doc.CompletedCells != 1 ||
		doc.ExpectedCells != len(runtimeBenchmarkPlannedCells()) {
		t.Fatalf("child doc = status %q complete %t %d/%d, want incomplete 1/%d",
			doc.Status, doc.Complete, doc.CompletedCells, doc.ExpectedCells,
			len(runtimeBenchmarkPlannedCells()))
	}
	isolatedStatus, throughputStatus := "", ""
	for _, cell := range doc.Cells {
		if cell.Scenario == "minimal-python" && cell.Broker == "redis" {
			switch {
			case cell.Workload == runtimeWorkloadIsolated:
				isolatedStatus = cell.Status
			case cell.Workload == runtimeWorkloadThroughput && cell.Size == 1000:
				throughputStatus = cell.Status
			}
		}
	}
	if isolatedStatus != "complete" || throughputStatus != "missing" {
		t.Fatalf("cell statuses after selection: isolated=%q throughput=%q, want complete/missing",
			isolatedStatus, throughputStatus)
	}
}

func TestRuntimeIOFixtureSafety(t *testing.T) {
	pythonIO := runtimePythonHandler("benchio-app",
		runtimeProfileHandlers(runtimeProfileIO, "python3.14", "main"))
	for _, want := range []string{
		fmt.Sprintf("payload = b\"x\" * %d", runtimeProfileIOBytes),
		`path = "/tmp/relay-bench-%d-%d.tmp" % (os.getpid(), next(_IO_COUNTER))`,
		"_IO_COUNTER = itertools.count()",
		"with open(path, \"wb\") as handle:",
		"with open(path, \"rb\") as handle:",
		"finally:",
		"os.unlink(path)",
		"except FileNotFoundError:",
	} {
		if !strings.Contains(pythonIO, want) {
			t.Errorf("Python I/O fixture missing %q", want)
		}
	}
	for _, forbidden := range []string{"os.system", "subprocess", "shell=True", "/apps"} {
		if strings.Contains(pythonIO, forbidden) {
			t.Errorf("Python I/O fixture contains %q", forbidden)
		}
	}

	nodeIO := runtimeNodeHandler("benchio-app",
		runtimeProfileHandlers(runtimeProfileIO, "nodejs24.x", "main"))
	for _, want := range []string{
		fmt.Sprintf("Buffer.alloc(%d, 0x78)", runtimeProfileIOBytes),
		"os.tmpdir()",
		"path.join(",
		`"relay-bench-" + process.pid + "-" + Date.now() + "-" + (ioCounter++) + ".tmp"`,
		"fs.writeFileSync(tmpPath, payload);",
		"fs.readFileSync(tmpPath);",
		"finally {",
		"fs.rmSync(tmpPath, { force: true });",
	} {
		if !strings.Contains(nodeIO, want) {
			t.Errorf("Node I/O fixture missing %q", want)
		}
	}
	for _, forbidden := range []string{"child_process", "execSync", "spawnSync", "/apps"} {
		if strings.Contains(nodeIO, forbidden) {
			t.Errorf("Node I/O fixture contains %q", forbidden)
		}
	}

	// Minimal-profile handlers must not receive any file I/O fixture.
	pythonMinimal := runtimePythonHandler("benchmin-app",
		runtimeProfileHandlers(runtimeProfileMinimal, "python3.14", "main"))
	for _, forbidden := range []string{"/tmp/relay-bench", "_work_io", "itertools"} {
		if strings.Contains(pythonMinimal, forbidden) {
			t.Errorf("minimal Python handler contains I/O fixture %q", forbidden)
		}
	}
	nodeMinimal := runtimeNodeHandler("benchmin-app",
		runtimeProfileHandlers(runtimeProfileMinimal, "nodejs24.x", "main"))
	for _, forbidden := range []string{"workIo", "os.tmpdir", "node:fs"} {
		if strings.Contains(nodeMinimal, forbidden) {
			t.Errorf("minimal Node handler contains I/O fixture %q", forbidden)
		}
	}
}
