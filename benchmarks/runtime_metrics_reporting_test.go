//go:build benchmark

package benchmarks

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRuntimeReclaimsAndHandlerRetriesPersistAndReport(t *testing.T) {
	scenario := runtimeTestScenario(t, "cross-app-io-5-python")
	cell := runtimeBenchmarkCell{
		scenario: scenario.name,
		broker:   "redis",
		workload: runtimeWorkloadThroughput,
		size:     500,
	}
	invocations := runtimeScenarioInvocationCount(scenario)
	res := runtimeScenarioResult{
		broker: "redis", scenario: scenario.name,
		workload: cell.workload, profile: scenario.profile,
		topology: scenario.topology, size: cell.size,
		workers: scenario.workers, handlersPerEv: invocations,
		apps: runtimeScenarioAppsOutput(scenario),
		runs: []runtimeRunResult{{
			broker: cell.broker, scenario: scenario.name,
			workload: cell.workload, profile: scenario.profile,
			topology: scenario.topology, size: cell.size, run: 1,
			workers: scenario.workers, handlersPerEv: invocations,
			completedEv: cell.size, completedInv: cell.size * invocations,
			redisMessageReclaims: 500, handlerRetries: 0, correctness: "OK",
		}},
	}
	res = finalizeRuntimeScenario(res)
	if res.med.redisMessageReclaims != 500 || res.med.handlerRetries != 0 {
		t.Fatalf("median reclaims/retries = %d/%d, want 500/0",
			res.med.redisMessageReclaims, res.med.handlerRetries)
	}
	info := runtimeReportInfo{isolatedRuns: runtimeBenchmarkIsolatedRuns}
	doc := buildRuntimeBaselineDocument([]runtimeScenarioResult{res}, info, nil)
	if len(doc.Results) != 1 || len(doc.Results[0].Runs) != 1 {
		t.Fatalf("results = %+v, want one result with one run", doc.Results)
	}
	exported := doc.Results[0]
	if exported.Runs[0].RedisMessageReclaims != 500 ||
		exported.Runs[0].HandlerRetries != 0 ||
		exported.Median.RedisMessageReclaims != 500 ||
		exported.Median.HandlerRetries != 0 {
		t.Fatalf("exported reclaims/retries = run %d/%d median %d/%d, want 500/0",
			exported.Runs[0].RedisMessageReclaims,
			exported.Runs[0].HandlerRetries,
			exported.Median.RedisMessageReclaims,
			exported.Median.HandlerRetries)
	}
	roundTrip := runtimeScenarioResultFromBaseline(exported)
	if len(roundTrip.runs) != 1 ||
		roundTrip.runs[0].redisMessageReclaims != 500 ||
		roundTrip.runs[0].handlerRetries != 0 {
		t.Fatalf("round-tripped run reclaims/retries = %+v", roundTrip.runs)
	}
	summary := renderRuntimeSummary([]runtimeScenarioResult{res}, info, doc)
	for _, want := range []string{
		"Redis message reclaims",
		"Handler retries",
		"| 0 | 0 | 500 | 0 | 0 | OK |",
		"do not alone fail",
	} {
		if !strings.Contains(summary, want) {
			t.Fatalf("summary missing %q:\n%s", want, summary)
		}
	}
	report := renderRuntimeReport([]runtimeScenarioResult{res}, info)
	for _, want := range []string{
		"Redis message reclaims",
		"Handler retries",
		"| 0 | 0 | 500 | 0 | 0 |",
	} {
		if !strings.Contains(report, want) {
			t.Fatalf("report missing %q:\n%s", want, report)
		}
	}
}

// runtimeRunMetricsFixture builds a single-worker harness whose metric
// deltas are otherwise clean, so only the reclaim and handler-retry
// deltas under test can affect validation.
func runtimeRunMetricsFixture(
	reclaims, matchingRetries, otherRetries float64,
) (*runtimeBrokerHarness, map[string]promSnapshot, map[string]promSnapshot) {
	harness := &runtimeBrokerHarness{
		workload: runtimeWorkloadThroughput,
		workers:  []*runtimeWorker{{nodeID: "node-1"}},
		apps: []runtimeAppFixture{{
			name: "app-a",
			spec: runtimeAppSpec{handlers: []runtimeHandlerSpec{
				{tag: "main"},
			}},
		}},
	}
	before := map[string]promSnapshot{
		"node-1": {
			{name: "relay_handler_invocations_total",
				labels: map[string]string{
					"app": "app-a", "handler": "handler.main",
					"outcome": "success"}, value: 10},
			{name: "relay_handler_duration_seconds_count",
				labels: map[string]string{"app": "app-a"}, value: 10},
			{name: "relay_events_received_total", value: 10},
			{name: "relay_events_matched_total", value: 10},
			{name: "relay_retries_total", value: 40},
			{name: "relay_function_retries_total",
				labels: map[string]string{"app": "app-a"}, value: 5},
			{name: "relay_function_retries_total",
				labels: map[string]string{"app": "other-app"}, value: 100},
		},
	}
	after := map[string]promSnapshot{
		"node-1": {
			{name: "relay_handler_invocations_total",
				labels: map[string]string{
					"app": "app-a", "handler": "handler.main",
					"outcome": "success"}, value: 12},
			{name: "relay_handler_duration_seconds_count",
				labels: map[string]string{"app": "app-a"}, value: 12},
			{name: "relay_events_received_total", value: 12},
			{name: "relay_events_matched_total", value: 12},
			{name: "relay_retries_total", value: 40 + reclaims},
			{name: "relay_function_retries_total",
				labels: map[string]string{"app": "app-a"},
				value:  5 + matchingRetries},
			{name: "relay_function_retries_total",
				labels: map[string]string{"app": "other-app"},
				value:  100 + otherRetries},
		},
	}
	return harness, before, after
}

func TestVerifyRuntimeRunMetricsRecordsReclaimsWithoutFailing(t *testing.T) {
	harness, before, after := runtimeRunMetricsFixture(500, 0, 900)

	var result runtimeRunResult
	errs := verifyRuntimeRunMetrics(
		harness, before, after, 2, false, &result)

	if len(errs) != 0 {
		t.Fatalf("nonzero Redis reclaims failed validation: %v", errs)
	}
	if result.redisMessageReclaims != 500 || result.handlerRetries != 0 {
		t.Fatalf("recorded reclaims/handler retries = %d/%d, want 500/0",
			result.redisMessageReclaims, result.handlerRetries)
	}
}

func TestVerifyRuntimeRunMetricsFailsOnHandlerRetries(t *testing.T) {
	harness, before, after := runtimeRunMetricsFixture(500, 3, 900)

	var result runtimeRunResult
	errs := verifyRuntimeRunMetrics(
		harness, before, after, 2, false, &result)

	if len(errs) != 1 ||
		!strings.Contains(errs[0].Error(), "handler retries = 3, want 0") {
		t.Fatalf("handler retry errors = %v, want one handler-retry error",
			errs)
	}
	if result.redisMessageReclaims != 500 || result.handlerRetries != 3 {
		t.Fatalf("recorded reclaims/handler retries = %d/%d, want 500/3",
			result.redisMessageReclaims, result.handlerRetries)
	}
}

func TestRuntimeMetricsDeltaAggregatesHandlerRetriesAcrossWorkers(t *testing.T) {
	workers := []*runtimeWorker{{nodeID: "node-1"}, {nodeID: "node-2"}}
	expected := []runtimeHandlerExpectation{
		{app: "app-a", handler: "handler.main"},
		{app: "app-b", handler: "handler.main"},
	}
	functionRetries := func(app string, value float64) promSample {
		return promSample{name: "relay_function_retries_total",
			labels: map[string]string{"app": app}, value: value}
	}
	before := map[string]promSnapshot{
		"node-1": {
			{name: "relay_retries_total", value: 10},
			functionRetries("app-a", 10),
			functionRetries("other-app", 100),
		},
		"node-2": {
			{name: "relay_retries_total", value: 5},
			functionRetries("app-a", 20),
			functionRetries("app-b", 3),
			functionRetries("other-app", 50),
		},
	}
	after := map[string]promSnapshot{
		"node-1": {
			{name: "relay_retries_total", value: 110},
			functionRetries("app-a", 13),
			functionRetries("app-b", 4),
			functionRetries("other-app", 1000),
		},
		"node-2": {
			{name: "relay_retries_total", value: 55},
			functionRetries("app-a", 21),
			functionRetries("app-b", 3),
			functionRetries("other-app", 60),
		},
	}

	delta := runtimeMetricsDelta(before, after, expected, workers)

	if delta.redisMessageReclaims != 150 {
		t.Fatalf("redis message reclaims = %d, want 150",
			delta.redisMessageReclaims)
	}
	if delta.handlerRetries != 8 {
		t.Fatalf("handler retries = %d, want 8 "+
			"(matching apps across both workers)", delta.handlerRetries)
	}
}

func TestRuntimeHandlerRetriesPersistDistinctFromReclaims(t *testing.T) {
	scenario := runtimeTestScenario(t, "cross-app-io-5-python")
	invocations := runtimeScenarioInvocationCount(scenario)
	pairs := []struct{ reclaims, retries int64 }{
		{500, 7}, {700, 11}, {900, 9},
	}
	runs := make([]runtimeRunResult, 0, len(pairs))
	for i, pair := range pairs {
		runs = append(runs, runtimeRunResult{
			broker: "redis", scenario: scenario.name,
			workload: runtimeWorkloadThroughput,
			profile:  scenario.profile, topology: scenario.topology,
			size: 500, run: i + 1, workers: scenario.workers,
			handlersPerEv: invocations,
			completedEv:   500, completedInv: 500 * invocations,
			redisMessageReclaims: pair.reclaims,
			handlerRetries:       pair.retries,
			// Handler retries fail validation, so these runs are
			// FAIL; persistence must still keep the counts distinct.
			correctness: "FAIL",
		})
	}
	res := runtimeScenarioResult{
		broker: "redis", scenario: scenario.name,
		workload: runtimeWorkloadThroughput, profile: scenario.profile,
		topology: scenario.topology, size: 500,
		workers: scenario.workers, handlersPerEv: invocations,
		apps: runtimeScenarioAppsOutput(scenario),
		runs: runs,
	}
	res = finalizeRuntimeScenario(res)
	if res.med.redisMessageReclaims != 700 || res.med.handlerRetries != 9 {
		t.Fatalf("median reclaims/retries = %d/%d, want 700/9",
			res.med.redisMessageReclaims, res.med.handlerRetries)
	}

	info := runtimeReportInfo{isolatedRuns: runtimeBenchmarkIsolatedRuns}
	doc := buildRuntimeBaselineDocument([]runtimeScenarioResult{res}, info, nil)
	if len(doc.Results) != 1 || len(doc.Results[0].Runs) != len(pairs) {
		t.Fatalf("results = %+v, want one result with %d runs",
			doc.Results, len(pairs))
	}
	exported := doc.Results[0]
	for i, pair := range pairs {
		if exported.Runs[i].RedisMessageReclaims != pair.reclaims ||
			exported.Runs[i].HandlerRetries != pair.retries {
			t.Fatalf("exported run %d reclaims/retries = %d/%d, want %d/%d",
				i+1, exported.Runs[i].RedisMessageReclaims,
				exported.Runs[i].HandlerRetries,
				pair.reclaims, pair.retries)
		}
	}
	if exported.Median.RedisMessageReclaims != 700 ||
		exported.Median.HandlerRetries != 9 {
		t.Fatalf("exported median reclaims/retries = %d/%d, want 700/9",
			exported.Median.RedisMessageReclaims,
			exported.Median.HandlerRetries)
	}

	raw, err := json.Marshal(exported)
	if err != nil {
		t.Fatalf("marshal exported result: %v", err)
	}
	for _, want := range []string{
		`"redisMessageReclaims":500`, `"handlerRetries":7`,
		`"redisMessageReclaims":700`, `"handlerRetries":11`,
		`"redisMessageReclaims":900`, `"handlerRetries":9`,
	} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("exported JSON missing %s:\n%s", want, raw)
		}
	}
	var decoded runtimeBaselineResult
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("decode exported JSON: %v", err)
	}
	if decoded.Median.RedisMessageReclaims != 700 ||
		decoded.Median.HandlerRetries != 9 {
		t.Fatalf("decoded median reclaims/retries = %d/%d, want 700/9",
			decoded.Median.RedisMessageReclaims,
			decoded.Median.HandlerRetries)
	}

	roundTrip := runtimeScenarioResultFromBaseline(decoded)
	if len(roundTrip.runs) != len(pairs) {
		t.Fatalf("round-tripped runs = %+v, want %d runs",
			roundTrip.runs, len(pairs))
	}
	for i, pair := range pairs {
		if roundTrip.runs[i].redisMessageReclaims != pair.reclaims ||
			roundTrip.runs[i].handlerRetries != pair.retries {
			t.Fatalf("round-tripped run %d reclaims/retries = %d/%d, want %d/%d",
				i+1, roundTrip.runs[i].redisMessageReclaims,
				roundTrip.runs[i].handlerRetries,
				pair.reclaims, pair.retries)
		}
	}
	if roundTrip.med.redisMessageReclaims != 700 ||
		roundTrip.med.handlerRetries != 9 {
		t.Fatalf("round-tripped median reclaims/retries = %d/%d, want 700/9",
			roundTrip.med.redisMessageReclaims,
			roundTrip.med.handlerRetries)
	}

	summary := renderRuntimeSummary([]runtimeScenarioResult{res}, info, doc)
	if got := strings.Count(summary, "| 700 | 9 | 0 | FAIL |"); got != 1 {
		t.Fatalf("summary reclaim/retry rows = %d, want 1:\n%s", got, summary)
	}
	report := renderRuntimeReport([]runtimeScenarioResult{res}, info)
	if got := strings.Count(report, "| 700 | 9 | 0 |"); got != 1 {
		t.Fatalf("report median reclaim/retry rows = %d, want 1:\n%s",
			got, report)
	}
	for _, want := range []string{
		"| 500 | 7 | 0 |", "| 700 | 11 | 0 |", "| 900 | 9 | 0 |",
	} {
		if got := strings.Count(report, want); got != 1 {
			t.Fatalf("report individual reclaim/retry row %q count = %d, want 1:\n%s",
				want, got, report)
		}
	}
	for _, rendered := range []string{summary, report} {
		if strings.Contains(rendered, "| 9 | 700 |") {
			t.Fatalf("reclaims and handler retries appear swapped:\n%s",
				rendered)
		}
	}
}

func TestRuntimeIsolatedReportShowsReclaimsAndHandlerRetries(t *testing.T) {
	scenario := runtimeTestScenario(t, "cross-app-io-5-python")
	invocations := runtimeScenarioInvocationCount(scenario)
	res := runtimeScenarioResult{
		broker: "redis", scenario: scenario.name,
		workload: runtimeWorkloadIsolated, profile: scenario.profile,
		topology: scenario.topology, size: 1,
		workers: scenario.workers, handlersPerEv: invocations,
		apps: runtimeScenarioAppsOutput(scenario),
		runs: []runtimeRunResult{{
			broker: "redis", scenario: scenario.name,
			workload: runtimeWorkloadIsolated,
			profile:  scenario.profile, topology: scenario.topology,
			size: 1, run: 1, workers: scenario.workers,
			handlersPerEv: invocations,
			completedEv:   1, completedInv: invocations,
			redisMessageReclaims: 500, handlerRetries: 7,
			correctness: "FAIL",
		}},
	}
	res = finalizeRuntimeScenario(res)

	info := runtimeReportInfo{isolatedRuns: runtimeBenchmarkIsolatedRuns}
	doc := buildRuntimeBaselineDocument([]runtimeScenarioResult{res}, info, nil)
	summary := renderRuntimeSummary([]runtimeScenarioResult{res}, info, doc)
	if got := strings.Count(summary, "| 500 | 7 | FAIL |"); got != 1 {
		t.Fatalf("summary isolated reclaim/retry rows = %d, want 1:\n%s",
			got, summary)
	}
	report := renderRuntimeReport([]runtimeScenarioResult{res}, info)
	if got := strings.Count(report, "| 500 | 7 | FAIL |"); got != 2 {
		t.Fatalf("report isolated reclaim/retry rows = %d, want 2:\n%s",
			got, report)
	}
	for _, rendered := range []string{summary, report} {
		if strings.Contains(rendered, "| 7 | 500 |") {
			t.Fatalf("reclaims and handler retries appear swapped:\n%s",
				rendered)
		}
	}
}

func TestRuntimeCellCheckpointPersistsRedisMessageReclaims(t *testing.T) {
	planned := runtimeBenchmarkPlannedCells()
	cell := planned[0]
	metadata := runtimeTestCheckpointMetadata()
	store := newRuntimeCheckpointStore(t.TempDir(), metadata)
	state := &runtimeBenchmarkRunState{checkpoints: store}

	result := runtimeUnitCellResult(t, cell, "OK")
	result.runs[0].redisMessageReclaims = 700
	result.runs[0].handlerRetries = 0
	result = finalizeRuntimeScenario(result)
	if result.med.redisMessageReclaims != 700 ||
		result.med.handlerRetries != 0 {
		t.Fatalf("median reclaims/retries = %d/%d, want 700/0",
			result.med.redisMessageReclaims, result.med.handlerRetries)
	}
	if err := recordRuntimeCellOutcome(
		state, cell, nil, true, true, result, nil); err != nil {
		t.Fatalf("record passed outcome: %v", err)
	}

	raw, err := os.ReadFile(filepath.Join(
		store.dir, runtimeCheckpointFileName(cell)))
	if err != nil {
		t.Fatalf("read persisted checkpoint: %v", err)
	}
	for _, want := range []string{
		`"redisMessageReclaims": 700`, `"handlerRetries": 0`,
	} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("checkpoint JSON missing %s:\n%s", want, raw)
		}
	}
	var persisted runtimeCellCheckpoint
	if err := json.Unmarshal(raw, &persisted); err != nil {
		t.Fatalf("decode persisted checkpoint: %v", err)
	}
	if persisted.Result == nil || len(persisted.Result.Runs) != 1 {
		t.Fatalf("persisted checkpoint result = %+v", persisted.Result)
	}
	if persisted.Result.Runs[0].RedisMessageReclaims != 700 ||
		persisted.Result.Runs[0].HandlerRetries != 0 ||
		persisted.Result.Median.RedisMessageReclaims != 700 ||
		persisted.Result.Median.HandlerRetries != 0 {
		t.Fatalf("persisted checkpoint reclaims/retries = run %d/%d median %d/%d, want 700/0",
			persisted.Result.Runs[0].RedisMessageReclaims,
			persisted.Result.Runs[0].HandlerRetries,
			persisted.Result.Median.RedisMessageReclaims,
			persisted.Result.Median.HandlerRetries)
	}

	recovery, err := loadRuntimeCellCheckpoints(store.dir, metadata)
	if err != nil {
		t.Fatalf("load checkpoints: %v", err)
	}
	if len(recovery.Rejected) != 0 || len(recovery.Results) != 1 {
		t.Fatalf("recovery = %+v, want one recovered result",
			recovery)
	}
	recovered := recovery.Results[0]
	if len(recovered.runs) != 1 ||
		recovered.runs[0].redisMessageReclaims != 700 ||
		recovered.runs[0].handlerRetries != 0 ||
		recovered.med.redisMessageReclaims != 700 ||
		recovered.med.handlerRetries != 0 {
		t.Fatalf("recovered reclaims/retries = runs %+v median %d/%d, want 700/0",
			recovered.runs, recovered.med.redisMessageReclaims,
			recovered.med.handlerRetries)
	}
}
