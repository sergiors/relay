//go:build benchmark

package benchmarks

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	stdruntime "runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/git"
	"relay/internal/testutil"
	"relay/internal/worker"
)

const (
	runtimeBenchmarkReadyTimeout     = 10 * time.Minute
	runtimeBenchmarkStopTimeout      = 2 * time.Minute
	runtimeBenchmarkCallbackPoll     = 20 * time.Millisecond
	runtimeBenchmarkSettlePoll       = 25 * time.Millisecond
	runtimeBenchmarkLocalSample      = 100 * time.Millisecond
	runtimeBenchmarkRemoteSampleTick = 10
	runtimeBenchmarkWarmupCap        = 1000
	runtimeBenchmarkIsolatedRuns     = 5
	runtimeSettleWait                = 2 * time.Minute

	runtimeAppConcurrency = 2
	runtimeAppMemory      = "256MiB"
	runtimeAppCPUs        = "1"
	runtimeAppPids        = 128
	runtimeHandlerTimeout = "30s"

	runtimeRedisStreamRetention     = "24h"
	runtimeRedisInvocationRetention = "48h"
	runtimeDLQRetention             = "168h"
	runtimeStatsRetention           = "168h"

	runtimeWorkloadIsolated   = "isolated"
	runtimeWorkloadThroughput = "throughput"

	runtimeProfileMinimal = "minimal"
	runtimeProfileIO      = "io"
	runtimeProfileCPU     = "cpu"
	runtimeProfileMixed   = "mixed"
	runtimeProfileUneven  = "uneven"
	runtimeProfileSleep   = "sleep"

	runtimeTopologySingle   = "single"
	runtimeTopologySameApp  = "same-app"
	runtimeTopologyCrossApp = "cross-app"

	runtimeProfileIOBytes       = 4096
	runtimeProfileIOCycles      = 8
	runtimeProfileMixedIOCycles = 4
	runtimeSimulatedSleepMs     = 100

	// Fixed CPU iteration quantities are sizing guidance calibrated locally
	// with Python 3.15.0 and Node 26.12.1, not with the provisioned Python
	// 3.14 and Node 24 container runtimes (local Python 3.15: 20000/10000
	// iterations ~1.9/0.9ms; local Node 26: 2000000/1000000 iterations
	// ~1.9/1.0ms). Container handler durations are measured and reported; no
	// deadline loop is used.
	runtimePythonCPUProfileIterations      = 20000
	runtimeNodeCPUProfileIterations        = 2000000
	runtimePythonMixedCPUProfileIterations = 10000
	runtimeNodeMixedCPUProfileIterations   = 1000000

	runtimeUnevenWaitShortMs  = 10
	runtimeUnevenWaitMediumMs = 50
	runtimeUnevenWaitLongMs   = 100
)

func runtimePhaseTimeout(size int) time.Duration {
	return 5*time.Minute + time.Duration(size)*20*time.Millisecond
}

type runtimeHandlerWork struct {
	sleepMs       int
	cpuIterations int
	ioCycles      int
}

func (w runtimeHandlerWork) description() string {
	var parts []string
	if w.sleepMs > 0 {
		parts = append(parts, fmt.Sprintf("sleep(%dms)", w.sleepMs))
	}
	if w.cpuIterations > 0 {
		parts = append(parts, fmt.Sprintf("cpu(%d fixed iterations)", w.cpuIterations))
	}
	if w.ioCycles > 0 {
		parts = append(parts, fmt.Sprintf("io(%d x %d bytes)", w.ioCycles, runtimeProfileIOBytes))
	}
	if len(parts) == 0 {
		return "minimal"
	}
	return strings.Join(parts, "+")
}

func runtimeCPUProfileIterations(runtimeID string) int {
	if strings.HasPrefix(runtimeID, "python") {
		return runtimePythonCPUProfileIterations
	}
	return runtimeNodeCPUProfileIterations
}

func runtimeMixedCPUProfileIterations(runtimeID string) int {
	if strings.HasPrefix(runtimeID, "python") {
		return runtimePythonMixedCPUProfileIterations
	}
	return runtimeNodeMixedCPUProfileIterations
}

func runtimeWorkForProfile(profile, runtimeID string) runtimeHandlerWork {
	switch profile {
	case runtimeProfileMinimal:
		return runtimeHandlerWork{}
	case runtimeProfileIO:
		return runtimeHandlerWork{ioCycles: runtimeProfileIOCycles}
	case runtimeProfileCPU:
		return runtimeHandlerWork{cpuIterations: runtimeCPUProfileIterations(runtimeID)}
	case runtimeProfileMixed:
		return runtimeHandlerWork{
			cpuIterations: runtimeMixedCPUProfileIterations(runtimeID),
			ioCycles:      runtimeProfileMixedIOCycles,
		}
	case runtimeProfileSleep:
		return runtimeHandlerWork{sleepMs: runtimeSimulatedSleepMs}
	default:
		return runtimeHandlerWork{}
	}
}

type runtimeHandlerSpec struct {
	tag  string
	work runtimeHandlerWork
}

type runtimeAppSpec struct {
	label    string
	handlers []runtimeHandlerSpec
}

type runtimeAppFixture struct {
	spec runtimeAppSpec
	name string
}

type runtimeScenario struct {
	name            string
	appPrefix       string
	runtimeID       string
	baseImage       string
	profile         string
	topology        string
	apps            []runtimeAppSpec
	sizes           []int
	workers         int
	isolatedSamples int
	note            string
}

type runtimeBenchmarkEnv struct {
	redisURI    string
	natsURI     string
	databaseURI string
	docker      *client.Client
}

func runtimeProfileHandlers(profile, runtimeID string, tags ...string) []runtimeHandlerSpec {
	work := runtimeWorkForProfile(profile, runtimeID)
	handlers := make([]runtimeHandlerSpec, 0, len(tags))
	for _, tag := range tags {
		handlers = append(handlers, runtimeHandlerSpec{tag: tag, work: work})
	}
	return handlers
}

func runtimeNumberedTags(count int) []string {
	tags := make([]string, 0, count)
	for i := 1; i <= count; i++ {
		tags = append(tags, fmt.Sprintf("h%d", i))
	}
	return tags
}

func runtimeCrossAppIOApps(runtimeID string, count int) []runtimeAppSpec {
	apps := make([]runtimeAppSpec, 0, count)
	for i := 1; i <= count; i++ {
		apps = append(apps, runtimeAppSpec{
			label:    fmt.Sprintf("app-%d", i),
			handlers: runtimeProfileHandlers(runtimeProfileIO, runtimeID, "main"),
		})
	}
	return apps
}

func runtimeBenchmarkScenarios() []runtimeScenario {
	return []runtimeScenario{
		{
			name: "minimal-python", appPrefix: "benchpy",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			profile: runtimeProfileMinimal, topology: runtimeTopologySingle,
			apps:  []runtimeAppSpec{{label: "app", handlers: runtimeProfileHandlers(runtimeProfileMinimal, "python3.14", "single")}},
			sizes: []int{1000, 10000}, workers: 1,
		},
		{
			name: "minimal-node", appPrefix: "benchnode",
			runtimeID: "nodejs24.x", baseImage: "node:24-alpine",
			profile: runtimeProfileMinimal, topology: runtimeTopologySingle,
			apps:  []runtimeAppSpec{{label: "app", handlers: runtimeProfileHandlers(runtimeProfileMinimal, "nodejs24.x", "single")}},
			sizes: []int{1000, 10000}, workers: 1,
		},
		{
			name: "simulated-100ms-python", appPrefix: "benchslow",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			profile: runtimeProfileSleep, topology: runtimeTopologySingle,
			apps:  []runtimeAppSpec{{label: "app", handlers: runtimeProfileHandlers(runtimeProfileSleep, "python3.14", "single")}},
			sizes: []int{1000}, workers: 1,
			note: "~100ms simulated sleep in the handler",
		},
		{
			name: "three-handlers-node", appPrefix: "benchthree",
			runtimeID: "nodejs24.x", baseImage: "node:24-alpine",
			profile: runtimeProfileMinimal, topology: runtimeTopologySameApp,
			apps:  []runtimeAppSpec{{label: "app", handlers: runtimeProfileHandlers(runtimeProfileMinimal, "nodejs24.x", "first", "second", "third")}},
			sizes: []int{1000}, workers: 1,
			note: "3 same-app matching handlers; one settled event = 3 invocations",
		},
		{
			name: "minimal-python-2workers", appPrefix: "bench2w",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			profile: runtimeProfileMinimal, topology: runtimeTopologySingle,
			apps:  []runtimeAppSpec{{label: "app", handlers: runtimeProfileHandlers(runtimeProfileMinimal, "python3.14", "single")}},
			sizes: []int{1000}, workers: 2,
			note: "2 Relay workers sharing one consumer group; app concurrency 2 per worker",
		},
		{
			name: "same-app-io-3-python", appPrefix: "benchio3",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			profile: runtimeProfileIO, topology: runtimeTopologySameApp,
			apps:  []runtimeAppSpec{{label: "app", handlers: runtimeProfileHandlers(runtimeProfileIO, "python3.14", runtimeNumberedTags(3)...)}},
			sizes: []int{500}, workers: 1,
			note: "3 same-app matching I/O handlers (distinct app/handler identities); 500 throughput events bounds cost",
		},
		{
			name: "same-app-io-5-python", appPrefix: "benchio5",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			profile: runtimeProfileIO, topology: runtimeTopologySameApp,
			apps:  []runtimeAppSpec{{label: "app", handlers: runtimeProfileHandlers(runtimeProfileIO, "python3.14", runtimeNumberedTags(5)...)}},
			sizes: []int{500}, workers: 1,
			note: "5 same-app matching I/O handlers (distinct app/handler identities); 500 throughput events bounds cost",
		},
		{
			name: "same-app-io-3-node", appPrefix: "benchion3",
			runtimeID: "nodejs24.x", baseImage: "node:24-alpine",
			profile: runtimeProfileIO, topology: runtimeTopologySameApp,
			apps:  []runtimeAppSpec{{label: "app", handlers: runtimeProfileHandlers(runtimeProfileIO, "nodejs24.x", runtimeNumberedTags(3)...)}},
			sizes: []int{500}, workers: 1,
			note: "3 same-app matching Node I/O handlers (distinct app/handler identities); 500 throughput events bounds cost",
		},
		{
			name: "same-app-cpu-node", appPrefix: "benchcpu",
			runtimeID: "nodejs24.x", baseImage: "node:24-alpine",
			profile: runtimeProfileCPU, topology: runtimeTopologySameApp,
			apps:  []runtimeAppSpec{{label: "app", handlers: runtimeProfileHandlers(runtimeProfileCPU, "nodejs24.x", "first", "second")}},
			sizes: []int{1000}, workers: 1,
			note: "2 same-app matching handlers doing fixed-iteration CPU work",
		},
		{
			name: "cross-app-minimal-python", appPrefix: "benchxmin",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			profile: runtimeProfileMinimal, topology: runtimeTopologyCrossApp,
			apps: []runtimeAppSpec{
				{label: "app-a", handlers: runtimeProfileHandlers(runtimeProfileMinimal, "python3.14", "main")},
				{label: "app-b", handlers: runtimeProfileHandlers(runtimeProfileMinimal, "python3.14", "main")},
			},
			sizes: []int{1000}, workers: 1,
			note: "2 apps each matching with handler.main; distinct app/handler invocation identities",
		},
		{
			name: "cross-app-mixed-node", appPrefix: "benchxmix",
			runtimeID: "nodejs24.x", baseImage: "node:24-alpine",
			profile: runtimeProfileMixed, topology: runtimeTopologyCrossApp,
			apps: []runtimeAppSpec{
				{label: "app-a", handlers: runtimeProfileHandlers(runtimeProfileMixed, "nodejs24.x", "main")},
				{label: "app-b", handlers: runtimeProfileHandlers(runtimeProfileMixed, "nodejs24.x", "main")},
			},
			sizes: []int{1000}, workers: 1,
			note: "2 apps each matching with fixed-iteration CPU and temporary-file I/O work",
		},
		{
			name: "cross-app-uneven-python", appPrefix: "benchxuneven",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			profile: runtimeProfileUneven, topology: runtimeTopologyCrossApp,
			apps: []runtimeAppSpec{
				{label: "app-wait-10", handlers: []runtimeHandlerSpec{{tag: "main", work: runtimeHandlerWork{sleepMs: runtimeUnevenWaitShortMs}}}},
				{label: "app-wait-50", handlers: []runtimeHandlerSpec{{tag: "main", work: runtimeHandlerWork{sleepMs: runtimeUnevenWaitMediumMs}}}},
				{label: "app-wait-100", handlers: []runtimeHandlerSpec{{tag: "main", work: runtimeHandlerWork{sleepMs: runtimeUnevenWaitLongMs}}}},
				{label: "app-cpu", handlers: []runtimeHandlerSpec{{tag: "main", work: runtimeWorkForProfile(runtimeProfileCPU, "python3.14")}}},
			},
			sizes: []int{200}, workers: 1,
			note: "uneven per-invocation work: explicit 10/50/100ms waits plus fixed-iteration CPU; 200 throughput events bounds cost",
		},
		{
			name: "cross-app-io-3-python", appPrefix: "benchxio3",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			profile: runtimeProfileIO, topology: runtimeTopologyCrossApp,
			apps:  runtimeCrossAppIOApps("python3.14", 3),
			sizes: []int{500}, workers: 1,
			note: "3-app cross-app I/O fanout (distinct app/handler identities); 500 throughput events bounds cost",
		},
		{
			name: "cross-app-io-5-python", appPrefix: "benchxio5",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			profile: runtimeProfileIO, topology: runtimeTopologyCrossApp,
			apps:  runtimeCrossAppIOApps("python3.14", 5),
			sizes: []int{500}, workers: 1,
			note: "5-app cross-app I/O fanout (distinct app/handler identities); 500 throughput events bounds cost",
		},
		{
			name: "cross-app-io-10-python", appPrefix: "benchxio10",
			runtimeID: "python3.14", baseImage: "python:3.14-slim",
			profile: runtimeProfileIO, topology: runtimeTopologyCrossApp,
			apps:  runtimeCrossAppIOApps("python3.14", 10),
			sizes: []int{500}, workers: 1,
			note: "10-app cross-app I/O fanout (distinct app/handler identities); 500 throughput events bounds cost",
		},
	}
}

func validateRuntimeScenario(sc runtimeScenario) error {
	if sc.name == "" {
		return fmt.Errorf("scenario name is empty")
	}
	if sc.workers < 1 {
		return fmt.Errorf("scenario %s workers = %d, want >= 1", sc.name, sc.workers)
	}
	if len(sc.apps) == 0 {
		return fmt.Errorf("scenario %s has no apps", sc.name)
	}
	if len(sc.sizes) == 0 {
		return fmt.Errorf("scenario %s has no throughput sizes", sc.name)
	}
	for _, size := range sc.sizes {
		if size < 1 {
			return fmt.Errorf("scenario %s throughput size = %d, want >= 1", sc.name, size)
		}
	}
	switch sc.runtimeID {
	case "python3.14", "nodejs24.x":
	default:
		return fmt.Errorf("scenario %s runtimeID = %q, want python3.14 or nodejs24.x", sc.name, sc.runtimeID)
	}
	switch sc.profile {
	case runtimeProfileMinimal, runtimeProfileIO, runtimeProfileCPU,
		runtimeProfileMixed, runtimeProfileUneven, runtimeProfileSleep:
	default:
		return fmt.Errorf("scenario %s profile = %q", sc.name, sc.profile)
	}
	switch sc.topology {
	case runtimeTopologySingle, runtimeTopologySameApp, runtimeTopologyCrossApp:
	default:
		return fmt.Errorf("scenario %s topology = %q", sc.name, sc.topology)
	}
	labels := make(map[string]bool, len(sc.apps))
	identities := 0
	for _, appSpec := range sc.apps {
		if appSpec.label == "" || !runtimeSafeIdentifier(appSpec.label, "-") {
			return fmt.Errorf("scenario %s has invalid app label %q", sc.name, appSpec.label)
		}
		if labels[appSpec.label] {
			return fmt.Errorf("scenario %s repeats app label %q", sc.name, appSpec.label)
		}
		labels[appSpec.label] = true
		if len(appSpec.handlers) == 0 {
			return fmt.Errorf("scenario %s app %s has no handlers", sc.name, appSpec.label)
		}
		tags := make(map[string]bool, len(appSpec.handlers))
		for _, handler := range appSpec.handlers {
			if handler.tag == "" || !runtimeSafeIdentifier(handler.tag, "") {
				return fmt.Errorf("scenario %s app %s has invalid handler tag %q",
					sc.name, appSpec.label, handler.tag)
			}
			if tags[handler.tag] {
				return fmt.Errorf("scenario %s app %s repeats handler %q",
					sc.name, appSpec.label, handler.tag)
			}
			tags[handler.tag] = true
			if handler.work.sleepMs < 0 || handler.work.cpuIterations < 0 || handler.work.ioCycles < 0 {
				return fmt.Errorf("scenario %s app %s handler %s has negative work",
					sc.name, appSpec.label, handler.tag)
			}
			identities++
		}
	}
	switch sc.topology {
	case runtimeTopologySingle:
		if len(sc.apps) != 1 || identities != 1 {
			return fmt.Errorf("scenario %s single topology has %d apps and %d identities, want 1 and 1",
				sc.name, len(sc.apps), identities)
		}
	case runtimeTopologySameApp:
		if len(sc.apps) != 1 || identities < 2 {
			return fmt.Errorf("scenario %s same-app topology has %d apps and %d identities, want 1 and >= 2",
				sc.name, len(sc.apps), identities)
		}
	case runtimeTopologyCrossApp:
		if len(sc.apps) < 2 || identities < 2 {
			return fmt.Errorf("scenario %s cross-app topology has %d apps and %d identities, want >= 2 and >= 2",
				sc.name, len(sc.apps), identities)
		}
	}
	if sc.profile != runtimeProfileUneven && sc.profile != runtimeProfileSleep {
		want := runtimeWorkForProfile(sc.profile, sc.runtimeID)
		for _, appSpec := range sc.apps {
			for _, handler := range appSpec.handlers {
				if handler.work != want {
					return fmt.Errorf("scenario %s profile %s handler %s work %+v differs from %+v",
						sc.name, sc.profile, handler.tag, handler.work, want)
				}
			}
		}
	}
	return nil
}

func runtimeSafeIdentifier(value, extra string) bool {
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '_':
		case extra != "" && strings.ContainsRune(extra, r):
		default:
			return false
		}
	}
	return true
}

func runtimeScenarioInvocationCount(sc runtimeScenario) int {
	total := 0
	for _, appSpec := range sc.apps {
		total += len(appSpec.handlers)
	}
	return total
}

func runtimeScenarioAppsOutput(sc runtimeScenario) []runtimeBaselineApp {
	apps := make([]runtimeBaselineApp, 0, len(sc.apps))
	for _, appSpec := range sc.apps {
		handlers := make([]runtimeBaselineHandler, 0, len(appSpec.handlers))
		for _, handler := range appSpec.handlers {
			handlers = append(handlers, runtimeBaselineHandler{
				Name: "handler." + handler.tag,
				Work: handler.work.description(),
			})
		}
		apps = append(apps, runtimeBaselineApp{
			Label:    appSpec.label,
			Handlers: handlers,
		})
	}
	return apps
}

type runtimeBenchmarkRunState struct {
	results     []runtimeScenarioResult
	failures    []runtimeBaselineFailure
	stage       string
	checkpoints *runtimeCheckpointStore
}

func (s *runtimeBenchmarkRunState) recordFailure(
	failure runtimeBaselineFailure,
) runtimeBaselineFailure {
	if strings.TrimSpace(failure.Error) == "" {
		failure.Error = "runtime benchmark failed; see test output"
	}
	s.failures = append(s.failures, failure)
	return failure
}

func runtimeCellFailure(
	cell runtimeBenchmarkCell, err error, apps []runtimeAppFixture,
) runtimeBaselineFailure {
	message := "cell subtest aborted before returning a result (t.Fatal); see test output"
	if err != nil {
		message = runtimeSanitizeFailureMessage(err.Error(), apps)
	}
	return runtimeBaselineFailure{
		Scenario: cell.scenario,
		Broker:   cell.broker,
		Workload: cell.workload,
		Size:     cell.size,
		Stage:    "cell",
		Error:    message,
	}
}

func (s *runtimeBenchmarkRunState) recordCellFailure(
	cell runtimeBenchmarkCell, err error, apps []runtimeAppFixture,
) runtimeBaselineFailure {
	failure := runtimeCellFailure(cell, err, apps)
	return s.recordFailure(failure)
}

func (s *runtimeBenchmarkRunState) hasScenarioFailure(scenario string) bool {
	for _, failure := range s.failures {
		if failure.Scenario == scenario {
			return true
		}
	}
	return false
}

func recordRuntimeCellOutcome(
	state *runtimeBenchmarkRunState, cell runtimeBenchmarkCell,
	apps []runtimeAppFixture, attempted, passed bool,
	result runtimeScenarioResult, err error,
) error {
	if !attempted {
		return nil
	}
	if passed && err == nil {
		if result.med.correctness == "OK" {
			state.results = append(state.results, result)
			return state.persistCellCheckpoint(
				cell, runtimeCellCheckpointComplete, &result, nil, apps)
		}
		state.results = append(state.results, result)
		failure := state.recordCellFailure(cell,
			fmt.Errorf("cell correctness = %q, want OK", result.med.correctness), apps)
		checkpointErr := state.persistCellCheckpoint(
			cell, runtimeCellCheckpointFailed, nil, &failure, apps)
		if checkpointErr != nil {
			return checkpointErr
		}
		return fmt.Errorf("cell %s correctness = %q, want OK",
			cell.key(), result.med.correctness)
	}
	if result.scenario != "" && len(result.runs) > 0 {
		state.results = append(state.results, finalizeRuntimeScenario(result))
	}
	failure := state.recordCellFailure(cell, err, apps)
	return state.persistCellCheckpoint(
		cell, runtimeCellCheckpointFailed, nil, &failure, apps)
}

func (s *runtimeBenchmarkRunState) persistCellCheckpoint(
	cell runtimeBenchmarkCell, status string,
	result *runtimeScenarioResult, failure *runtimeBaselineFailure,
	apps []runtimeAppFixture,
) error {
	if s.checkpoints == nil {
		return nil
	}
	var exported *runtimeBaselineResult
	if status == runtimeCellCheckpointComplete && result != nil {
		converted := runtimeBaselineResultFromScenario(*result)
		exported = &converted
	}
	if err := s.checkpoints.writeCell(cell, status, exported, failure); err != nil {
		s.recordFailure(runtimeBaselineFailure{
			Scenario: cell.scenario,
			Broker:   cell.broker,
			Workload: cell.workload,
			Size:     cell.size,
			Stage:    "checkpoint",
			Error:    "persist cell checkpoint failed; see test output",
		})
		return fmt.Errorf("persist cell checkpoint %s: %w", cell.key(), err)
	}
	return nil
}

func runRuntimeBenchmarkCell(
	t *testing.T, state *runtimeBenchmarkRunState,
	cell runtimeBenchmarkCell, apps []runtimeAppFixture,
	fn func(t *testing.T) (runtimeScenarioResult, error),
) {
	t.Helper()
	attempted := false
	var result runtimeScenarioResult
	var err error
	ok := t.Run(cell.subtestName(), func(t *testing.T) {
		attempted = true
		result, err = fn(t)
		if err != nil {
			t.Error(err)
		}
	})
	if persistErr := recordRuntimeCellOutcome(
		state, cell, apps, attempted, ok, result, err); persistErr != nil {
		t.Error(persistErr)
	}
}

func TestRuntimeBenchmark(t *testing.T) {
	state := &runtimeBenchmarkRunState{}
	var root string
	var output runtimeBenchmarkOutput
	var info runtimeReportInfo
	var env runtimeBenchmarkEnv
	finalWritten := false
	defer func() {
		if finalWritten || output.dir == "" {
			return
		}
		if t.Failed() && len(state.failures) == 0 {
			state.recordFailure(runtimeBaselineFailure{
				Stage: state.stage,
				Error: "runtime benchmark failed before completion; see test output",
			})
		}
		for _, warning := range state.reconcileCellCheckpoints() {
			t.Logf("runtime checkpoint recovery warning: %v", warning)
		}
		doc := buildRuntimeBaselineDocument(state.results, info, state.failures)
		summary := renderRuntimeSummary(state.results, info, doc)
		resultsPath, summaryPath, err := writeRuntimeBenchmarkArtifacts(
			root, output, doc, summary)
		if err != nil {
			t.Logf("write incomplete runtime benchmark artifacts under %s: %v",
				output.dir, err)
			return
		}
		t.Logf("incomplete runtime benchmark artifact written to %s and %s",
			resultsPath, summaryPath)
	}()

	state.stage = "output"
	var err error
	root, err = runtimeBenchmarkModuleRoot()
	if err != nil {
		t.Fatalf("locate module root: %v", err)
	}
	output, err = prepareRuntimeBenchmarkOutput(root, time.Now().UTC())
	if err != nil {
		t.Fatalf("prepare runtime benchmark output directory: %v", err)
	}
	info.platform = captureRuntimePlatformMetadata()
	info.availableCPUs = stdruntime.NumCPU()
	info.appConcurrency = runtimeAppConcurrency
	info.memoryLimit = runtimeAppMemory
	info.cpusLimit = runtimeAppCPUs
	info.pidsLimit = runtimeAppPids
	info.isolatedRuns = runtimeBenchmarkIsolatedRuns

	state.stage = "platform"
	requireRuntimeBenchmarkPlatform(t)
	requireRuntimeBenchmarkPaths(t)

	state.stage = "environment"
	env = runtimeBenchmarkEnv{
		redisURI:    testutil.RequireEnv(t, "TEST_REDIS_URI"),
		natsURI:     testutil.RequireEnv(t, "TEST_NATS_URI"),
		databaseURI: testutil.RequireEnv(t, "TEST_DATABASE_URI"),
		docker:      testutil.RequireDocker(t),
	}
	if _, err := os.Stat(git.ConfigPath); err == nil {
		t.Fatalf("runtime benchmark requires no configured Git source at %s", git.ConfigPath)
	}
	info.dockerVersion = captureRuntimeDockerVersion(env.docker)
	info.postgresVersion = captureRuntimePostgresVersion(env.databaseURI)

	state.stage = "source"
	source, err := captureRuntimeSourceMetadata(root, output.base)
	if err != nil {
		t.Fatalf("capture source metadata: %v", err)
	}
	info.source = source
	state.checkpoints = newRuntimeCheckpointStore(output.dir, runtimeCheckpointRunMetadata{
		SchemaVersion: runtimeCheckpointSchemaVersion,
		Benchmark:     runtimeBaselineName,
		RunID:         output.runID,
		Source:        source,
	})
	binary := buildRuntimeRelayBinary(t, root)
	callbacks := newRuntimeCallbackServer(t)
	var runSeq atomic.Int64

	state.stage = "matrix"
	for _, sc := range runtimeBenchmarkScenarios() {
		sc := sc
		scenarioAttempted := false
		scenarioPassed := t.Run(sc.name, func(t *testing.T) {
			scenarioAttempted = true
			if err := validateRuntimeScenario(sc); err != nil {
				t.Fatalf("invalid runtime benchmark scenario %s: %v", sc.name, err)
			}
			apps := writeRuntimeScenarioApps(t, env.docker, sc, callbacks.callbackURL)
			for _, broker := range []string{"redis", "nats"} {
				broker := broker
				isolated := runtimeBenchmarkCell{
					scenario: sc.name, broker: broker,
					workload: runtimeWorkloadIsolated, size: 1,
				}
				runRuntimeBenchmarkCell(t, state, isolated, apps,
					func(t *testing.T) (runtimeScenarioResult, error) {
						return runRuntimeBrokerScenario(
							t, env, binary, callbacks, apps, sc, broker,
							runtimeWorkloadIsolated, 1, runtimeBenchmarkIsolatedRuns, &runSeq,
						)
					})
				for _, size := range sc.sizes {
					size := size
					throughput := runtimeBenchmarkCell{
						scenario: sc.name, broker: broker,
						workload: runtimeWorkloadThroughput, size: size,
					}
					runRuntimeBenchmarkCell(t, state, throughput, apps,
						func(t *testing.T) (runtimeScenarioResult, error) {
							return runRuntimeBrokerScenario(
								t, env, binary, callbacks, apps, sc, broker,
								runtimeWorkloadThroughput, size, measuredRuns, &runSeq,
							)
						})
				}
			}
		})
		if scenarioAttempted && !scenarioPassed && !state.hasScenarioFailure(sc.name) {
			state.recordFailure(runtimeBaselineFailure{
				Scenario: sc.name,
				Stage:    "scenario",
				Error:    "scenario subtest failed; see test output",
			})
		}
	}

	state.stage = "finalize"
	for _, warning := range state.reconcileCellCheckpoints() {
		t.Logf("runtime checkpoint recovery warning: %v", warning)
	}
	var lateFailure string
	if len(state.results) == 0 {
		lateFailure = "runtime benchmark produced no results"
		state.recordFailure(runtimeBaselineFailure{
			Stage: "matrix",
			Error: lateFailure,
		})
	}
	var settings runtimeWorkerSettings
	if len(state.results) > 0 {
		settings = state.results[0].settings
		for _, result := range state.results {
			if result.settings != settings {
				lateFailure = fmt.Sprintf(
					"worker settings differ between %s/%s and %s/%s: %+v vs %+v",
					state.results[0].broker, state.results[0].scenario,
					result.broker, result.scenario, settings, result.settings)
				state.recordFailure(runtimeBaselineFailure{
					Stage: "settings",
					Error: lateFailure,
				})
				break
			}
		}
	}
	versions := make(map[string]string)
	for _, result := range state.results {
		if result.runtimeID == "" {
			continue
		}
		desc := result.runtimeBase
		if result.runtimeVer != "" {
			if desc != "" {
				desc += ", "
			}
			desc += result.runtimeVer
		}
		if desc != "" {
			versions[result.runtimeID] = desc
		}
	}
	brokers := make(map[string]string)
	for _, result := range state.results {
		if result.brokerVersion != "" {
			brokers[result.broker] = result.brokerVersion
		}
	}
	info.settings = settings
	info.versions = versions
	info.brokers = brokers

	unchanged, sourceAfter, sourceErr := runtimeSourceMetadataUnchanged(
		root, source, output.base)
	if sourceErr != nil {
		message := fmt.Sprintf("verify source metadata after runtime benchmark: %v", sourceErr)
		state.recordFailure(runtimeBaselineFailure{Stage: "source", Error: message})
		if lateFailure == "" {
			lateFailure = message
		}
	} else if !unchanged {
		message := fmt.Sprintf(
			"source checkout changed during runtime benchmark: head=%s/%s fingerprint=%s/%s",
			source.Head, sourceAfter.Head,
			source.WorktreeFingerprint, sourceAfter.WorktreeFingerprint)
		state.recordFailure(runtimeBaselineFailure{Stage: "source", Error: message})
		if lateFailure == "" {
			lateFailure = message
		}
	}
	if t.Failed() && len(state.failures) == 0 {
		state.recordFailure(runtimeBaselineFailure{
			Stage: state.stage,
			Error: "runtime benchmark failed; see test output",
		})
	}

	t.Log("\n" + renderRuntimeReport(state.results, info))
	doc := buildRuntimeBaselineDocument(state.results, info, state.failures)
	summary := renderRuntimeSummary(state.results, info, doc)
	resultsPath, summaryPath, err := writeRuntimeBenchmarkArtifacts(
		root, output, doc, summary)
	finalWritten = true
	if err != nil {
		t.Fatalf("write runtime benchmark artifacts under %s: %v", output.dir, err)
	}
	t.Logf("runtime benchmark results written to %s; summary written to %s",
		resultsPath, summaryPath)
	if lateFailure != "" {
		t.Fatalf("%s (artifacts retained at %s and %s)",
			lateFailure, resultsPath, summaryPath)
	}
}

func captureRuntimeDockerVersion(docker *client.Client) string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result, err := docker.ServerVersion(ctx, client.ServerVersionOptions{})
	if err != nil || strings.TrimSpace(result.Version) == "" {
		return "unavailable"
	}
	return result.Version
}

func captureRuntimePostgresVersion(databaseURI string) string {
	db, err := sql.Open("pgx", databaseURI)
	if err != nil {
		return "unavailable"
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var version string
	if err := db.QueryRowContext(ctx,
		`SELECT current_setting('server_version')`).Scan(&version); err != nil {
		return "unavailable"
	}
	if strings.TrimSpace(version) == "" {
		return "unavailable"
	}
	return version
}

func runtimeSourceMetadataUnchanged(
	root string, initial runtimeBaselineSource, exclude ...string,
) (bool, runtimeBaselineSource, error) {
	after, err := captureRuntimeSourceMetadata(root, exclude...)
	if err != nil {
		return false, runtimeBaselineSource{}, err
	}
	return initial.WorktreeFingerprint == after.WorktreeFingerprint, after, nil
}

func requireRuntimeBenchmarkPaths(t *testing.T) {
	t.Helper()
	if err := requireRuntimeBenchmarkRoot(os.Geteuid()); err != nil {
		t.Fatalf("%v", err)
	}
	if err := requireWritableRuntimeBenchmarkDirectories(
		app.Dir, filepath.Dir(worker.SocketPath)); err != nil {
		t.Fatalf("%v", err)
	}
}

func requireRuntimeBenchmarkRoot(euid int) error {
	if euid == 0 {
		return nil
	}
	return fmt.Errorf(
		"runtime benchmark requires root (effective UID 0, got %d): each worker "+
			"child creates a private mount namespace and mounts a private tmpfs "+
			"over %s via `mount --make-rprivate /` so concurrent workers isolate "+
			"their control sockets; grant root or run through "+
			"make ci-local-benchmark-runtime",
		euid, filepath.Dir(worker.SocketPath))
}

func requireWritableRuntimeBenchmarkDirectories(dirs ...string) error {
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf(
				"runtime benchmark requires writable fixed directory %s: "+
					"prepare directory: %w; grant the current user write access "+
					"or run through make ci-local-benchmark-runtime",
				dir, err)
		}
		probe, err := os.CreateTemp(dir, ".relay-benchmark-write-*")
		if err != nil {
			return fmt.Errorf(
				"runtime benchmark requires writable fixed directory %s: %w; "+
					"grant the current user write access or run through "+
					"make ci-local-benchmark-runtime",
				dir, err)
		}
		name := probe.Name()
		closeErr := probe.Close()
		removeErr := os.Remove(name)
		if closeErr != nil {
			return fmt.Errorf(
				"runtime benchmark requires writable fixed directory %s: "+
					"close write probe: %w", dir, closeErr)
		}
		if removeErr != nil {
			return fmt.Errorf(
				"runtime benchmark requires writable fixed directory %s: "+
					"remove write probe: %w", dir, removeErr)
		}
	}
	return nil
}

func buildRuntimeRelayBinary(t *testing.T, root string) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "relay")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd")
	cmd.Dir = root
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build Relay binary: %v\n%s", err, out)
	}
	return binary
}

func runtimeBenchmarkModuleRoot() (string, error) {
	if _, file, _, ok := stdruntime.Caller(0); ok {
		dir := filepath.Dir(file)
		for i := 0; i < 5; i++ {
			if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
				return dir, nil
			}
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for dir := wd; ; dir = filepath.Dir(dir) {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found from %s", wd)
		}
	}
}

func writeRuntimeScenarioApps(
	t *testing.T, docker *client.Client, sc runtimeScenario, callbackURL string,
) []runtimeAppFixture {
	t.Helper()
	fixtures := make([]runtimeAppFixture, 0, len(sc.apps))
	used := make(map[string]bool, len(sc.apps))
	for _, appSpec := range sc.apps {
		name := testutil.UniqueName(t, sc.appPrefix+"-"+appSpec.label)
		if used[name] {
			t.Fatalf("runtime app name collision for %s", name)
		}
		used[name] = true
		dir := filepath.Join(app.Dir, name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("create app dir %s: %v", dir, err)
		}
		appName := name
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		t.Cleanup(func() { removeRuntimeAppImages(t, docker, appName) })
		writeRuntimeFile(t, filepath.Join(dir, "template.yaml"),
			runtimeAppTemplate(appSpec, sc.runtimeID, callbackURL))
		if strings.HasPrefix(sc.runtimeID, "python") {
			writeRuntimeFile(t, filepath.Join(dir, "handler.py"),
				runtimePythonHandler(name, appSpec.handlers))
		} else {
			writeRuntimeFile(t, filepath.Join(dir, "handler.js"),
				runtimeNodeHandler(name, appSpec.handlers))
		}
		fixtures = append(fixtures, runtimeAppFixture{spec: appSpec, name: name})
	}
	return fixtures
}

func writeRuntimeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func runtimeAppTemplate(appSpec runtimeAppSpec, runtimeID, callbackURL string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "runtime: %s\nconcurrency: %d\nresources:\n"+
		"  memory: %s\n  cpus: %s\n  pids: %d\nenv:\n  CALLBACK_URL: %q\nevents:\n",
		runtimeID, runtimeAppConcurrency, runtimeAppMemory,
		runtimeAppCPUs, runtimeAppPids, callbackURL)
	for _, handler := range appSpec.handlers {
		fmt.Fprintf(&b, "  - handler: handler.%s\n    timeout: %s\n"+
			"    retries: 0\n    pattern:\n      recordType: [INSERT]\n"+
			"      tableName: [users]\n", handler.tag, runtimeHandlerTimeout)
	}
	return b.String()
}

func runtimePythonHandler(appName string, handlers []runtimeHandlerSpec) string {
	needsIO, needsCPU := false, false
	for _, handler := range handlers {
		if handler.work.ioCycles > 0 {
			needsIO = true
		}
		if handler.work.cpuIterations > 0 {
			needsCPU = true
		}
	}
	var b strings.Builder
	b.WriteString("import json\nimport os\nimport time\nimport urllib.request\n")
	if needsIO {
		b.WriteString("import itertools\n\n_IO_COUNTER = itertools.count()\n")
	}
	fmt.Fprintf(&b, "\n_APP = %q\n", appName)
	b.WriteString(`
# The callback server is directly reachable from the container; bypass any
# container proxy environment so callbacks do not depend on proxy behavior.
_CALLBACK_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

def _send(event, handler, work_ms, started_at_ms, ended_at_ms):
    body = json.dumps({
        "app": _APP,
        "eventId": event["newImage"]["eventId"],
        "handler": handler,
        "workMs": work_ms,
        "startedAtMs": started_at_ms,
        "endedAtMs": ended_at_ms,
    }).encode("utf-8")
    request = urllib.request.Request(
        os.environ["CALLBACK_URL"],
        data=body,
        headers={"content-type": "application/json"},
        method="POST",
    )
    with _CALLBACK_OPENER.open(request, timeout=10) as response:
        response.read()

`)
	if needsCPU {
		b.WriteString(`def _work_cpu(iterations):
    value = 1
    for _ in range(iterations):
        value = (value * 1103515245 + 12345) & 0x7fffffff
    return value

`)
	}
	if needsIO {
		fmt.Fprintf(&b, `def _work_io(cycles):
    payload = b"x" * %d
    for _ in range(cycles):
        path = "/tmp/relay-bench-%%d-%%d.tmp" %% (os.getpid(), next(_IO_COUNTER))
        try:
            with open(path, "wb") as handle:
                handle.write(payload)
            with open(path, "rb") as handle:
                handle.read()
        finally:
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass

`, runtimeProfileIOBytes)
	}
	for _, handler := range handlers {
		fmt.Fprintf(&b, "def %s(event, context):\n"+
			"    started_at_ms = time.time() * 1000.0\n"+
			"    start = time.perf_counter()\n", handler.tag)
		if handler.work.sleepMs > 0 {
			fmt.Fprintf(&b, "    time.sleep(%.3f)\n", float64(handler.work.sleepMs)/1000)
		}
		if handler.work.cpuIterations > 0 {
			fmt.Fprintf(&b, "    _work_cpu(%d)\n", handler.work.cpuIterations)
		}
		if handler.work.ioCycles > 0 {
			fmt.Fprintf(&b, "    _work_io(%d)\n", handler.work.ioCycles)
		}
		fmt.Fprintf(&b, "    ended_at_ms = time.time() * 1000.0\n"+
			"    work_ms = (time.perf_counter() - start) * 1000.0\n"+
			"    _send(event, %q, work_ms, started_at_ms, ended_at_ms)\n\n",
			"handler."+handler.tag)
	}
	return b.String()
}

func runtimeNodeHandler(appName string, handlers []runtimeHandlerSpec) string {
	needsIO, needsCPU := false, false
	for _, handler := range handlers {
		if handler.work.ioCycles > 0 {
			needsIO = true
		}
		if handler.work.cpuIterations > 0 {
			needsCPU = true
		}
	}
	var b strings.Builder
	if needsIO {
		b.WriteString("import fs from \"node:fs\";\nimport os from \"node:os\";\nimport path from \"node:path\";\n")
	}
	fmt.Fprintf(&b, "\nconst APP = %s;\n", strconv.Quote(appName))
	b.WriteString(`
const send = async (handler, event, workMs, startedAtMs, endedAtMs) => {
  const response = await fetch(process.env.CALLBACK_URL, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      app: APP,
      eventId: event.newImage.eventId,
      handler,
      workMs,
      startedAtMs,
      endedAtMs,
    }),
  });
  if (!response.ok) {
    throw new Error("callback failed: " + response.status);
  }
};

`)
	if needsCPU {
		b.WriteString(`const workCpu = (iterations) => {
  let value = 1;
  for (let i = 0; i < iterations; i++) {
    value = (Math.imul(value, 1103515245) + 12345) | 0;
  }
  return value;
};

`)
	}
	if needsIO {
		fmt.Fprintf(&b, `let ioCounter = 0;
const workIo = (cycles) => {
  const payload = Buffer.alloc(%d, 0x78);
  for (let i = 0; i < cycles; i++) {
    const tmpPath = path.join(
      os.tmpdir(),
      "relay-bench-" + process.pid + "-" + Date.now() + "-" + (ioCounter++) + ".tmp",
    );
    try {
      fs.writeFileSync(tmpPath, payload);
      fs.readFileSync(tmpPath);
    } finally {
      fs.rmSync(tmpPath, { force: true });
    }
  }
};

`, runtimeProfileIOBytes)
	}
	for _, handler := range handlers {
		fmt.Fprintf(&b, "export async function %s(event) {\n"+
			"  const startedAtMs = performance.timeOrigin + performance.now();\n"+
			"  const start = process.hrtime.bigint();\n", handler.tag)
		if handler.work.sleepMs > 0 {
			fmt.Fprintf(&b, "  await new Promise((resolve) => setTimeout(resolve, %d));\n",
				handler.work.sleepMs)
		}
		if handler.work.cpuIterations > 0 {
			fmt.Fprintf(&b, "  workCpu(%d);\n", handler.work.cpuIterations)
		}
		if handler.work.ioCycles > 0 {
			fmt.Fprintf(&b, "  workIo(%d);\n", handler.work.ioCycles)
		}
		fmt.Fprintf(&b, "  const endedAtMs = performance.timeOrigin + performance.now();\n"+
			"  const workMs = Number(process.hrtime.bigint() - start) / 1e6;\n"+
			"  await send(%q, event, workMs, startedAtMs, endedAtMs);\n}\n\n",
			"handler."+handler.tag)
	}
	return b.String()
}
