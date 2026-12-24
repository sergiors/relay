//go:build benchmark

package benchmarks

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

const (
	runtimeCheckpointSchemaVersion = 1
	runtimeCheckpointDirName       = "checkpoints"
	runtimeCellCheckpointComplete  = "complete"
	runtimeCellCheckpointFailed    = "failed"
)

type runtimeCheckpointRunMetadata struct {
	SchemaVersion int                   `json:"schemaVersion"`
	Benchmark     string                `json:"benchmark"`
	RunID         string                `json:"runId"`
	Source        runtimeBaselineSource `json:"source"`
}

type runtimeCellCheckpoint struct {
	SchemaVersion int                     `json:"schemaVersion"`
	Benchmark     string                  `json:"benchmark"`
	RunID         string                  `json:"runId"`
	Source        runtimeBaselineSource   `json:"source"`
	Scenario      string                  `json:"scenario"`
	Broker        string                  `json:"broker"`
	Workload      string                  `json:"workload"`
	Events        int                     `json:"events"`
	Subtest       string                  `json:"subtest"`
	Status        string                  `json:"status"`
	Result        *runtimeBaselineResult  `json:"result,omitempty"`
	Failure       *runtimeBaselineFailure `json:"failure,omitempty"`
}

type runtimeCheckpointRejection struct {
	File   string `json:"file"`
	Reason string `json:"reason"`
}

type runtimeCheckpointRecovery struct {
	Results  []runtimeScenarioResult
	Failures []runtimeBaselineFailure
	Rejected []runtimeCheckpointRejection
}

type runtimeCheckpointStore struct {
	dir      string
	metadata runtimeCheckpointRunMetadata
}

func newRuntimeCheckpointStore(runDir string, metadata runtimeCheckpointRunMetadata) *runtimeCheckpointStore {
	return &runtimeCheckpointStore{
		dir:      filepath.Join(runDir, runtimeCheckpointDirName),
		metadata: metadata,
	}
}

func runtimeCheckpointFileName(cell runtimeBenchmarkCell) string {
	sum := sha256.Sum256([]byte(cell.key()))
	return "cell-" + hex.EncodeToString(sum[:]) + ".json"
}

func (s *runtimeCheckpointStore) writeCell(
	cell runtimeBenchmarkCell, status string,
	result *runtimeBaselineResult, failure *runtimeBaselineFailure,
) error {
	if s == nil {
		return nil
	}
	checkpoint := runtimeCellCheckpoint{
		SchemaVersion: s.metadata.SchemaVersion,
		Benchmark:     s.metadata.Benchmark,
		RunID:         s.metadata.RunID,
		Source:        s.metadata.Source,
		Scenario:      cell.scenario,
		Broker:        cell.broker,
		Workload:      cell.workload,
		Events:        cell.size,
		Subtest:       cell.subtestName(),
		Status:        status,
		Result:        result,
		Failure:       failure,
	}
	if err := validateRuntimeCellCheckpoint(checkpoint, s.metadata); err != nil {
		return fmt.Errorf("validate cell checkpoint: %w", err)
	}
	data, err := encodeRuntimeCellCheckpoint(checkpoint)
	if err != nil {
		return err
	}
	path := filepath.Join(s.dir, runtimeCheckpointFileName(cell))
	if err := writeAtomicRuntimeArtifact(path, data); err != nil {
		return fmt.Errorf("write cell checkpoint: %w", err)
	}
	return nil
}

func encodeRuntimeCellCheckpoint(checkpoint runtimeCellCheckpoint) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(checkpoint); err != nil {
		return nil, fmt.Errorf("encode cell checkpoint: %w", err)
	}
	data := buf.Bytes()
	if !json.Valid(data) {
		return nil, fmt.Errorf("encoded cell checkpoint is not valid JSON")
	}
	return data, nil
}

func runtimeCellForCheckpoint(checkpoint runtimeCellCheckpoint) runtimeBenchmarkCell {
	return runtimeBenchmarkCell{
		scenario: checkpoint.Scenario,
		broker:   checkpoint.Broker,
		workload: checkpoint.Workload,
		size:     checkpoint.Events,
	}
}

func runtimePlannedCellMatch(cell runtimeBenchmarkCell) (runtimeBenchmarkCell, bool) {
	for _, planned := range runtimeBenchmarkPlannedCells() {
		if planned.key() == cell.key() {
			return planned, true
		}
	}
	return runtimeBenchmarkCell{}, false
}

func validateRuntimeCellCheckpoint(
	checkpoint runtimeCellCheckpoint, expected runtimeCheckpointRunMetadata,
) error {
	if expected.RunID == "" {
		return fmt.Errorf("expected run ID is empty")
	}
	if checkpoint.SchemaVersion != runtimeCheckpointSchemaVersion {
		return fmt.Errorf("schemaVersion = %d, want %d",
			checkpoint.SchemaVersion, runtimeCheckpointSchemaVersion)
	}
	if checkpoint.Benchmark != runtimeBaselineName {
		return fmt.Errorf("benchmark = %q, want %q",
			checkpoint.Benchmark, runtimeBaselineName)
	}
	if checkpoint.RunID != expected.RunID {
		return fmt.Errorf("runId = %q, want %q",
			checkpoint.RunID, expected.RunID)
	}
	if checkpoint.Source != expected.Source {
		return fmt.Errorf("source metadata does not match the run")
	}
	cell := runtimeCellForCheckpoint(checkpoint)
	planned, ok := runtimePlannedCellMatch(cell)
	if !ok {
		return fmt.Errorf("cell %s is not part of the planned matrix", cell.key())
	}
	if checkpoint.Subtest != planned.subtestName() {
		return fmt.Errorf("subtest = %q, want %q",
			checkpoint.Subtest, planned.subtestName())
	}
	switch checkpoint.Status {
	case runtimeCellCheckpointComplete:
		if checkpoint.Failure != nil {
			return fmt.Errorf("complete checkpoint carries a failure")
		}
		if checkpoint.Result == nil {
			return fmt.Errorf("complete checkpoint is missing its result")
		}
		if err := validateRuntimeCheckpointResult(checkpoint.Result, cell); err != nil {
			return err
		}
	case runtimeCellCheckpointFailed:
		if checkpoint.Result != nil {
			return fmt.Errorf("failed checkpoint carries a measurement result")
		}
		if checkpoint.Failure == nil {
			return fmt.Errorf("failed checkpoint is missing its failure")
		}
		if checkpoint.Failure.Scenario != checkpoint.Scenario ||
			checkpoint.Failure.Broker != checkpoint.Broker ||
			checkpoint.Failure.Workload != checkpoint.Workload ||
			checkpoint.Failure.Size != checkpoint.Events {
			return fmt.Errorf("failed checkpoint failure identity does not match its cell")
		}
		if strings.TrimSpace(checkpoint.Failure.Stage) == "" ||
			strings.TrimSpace(checkpoint.Failure.Error) == "" {
			return fmt.Errorf("failed checkpoint has empty failure stage or error")
		}
	default:
		return fmt.Errorf("status = %q, want %q or %q",
			checkpoint.Status, runtimeCellCheckpointComplete, runtimeCellCheckpointFailed)
	}
	return nil
}

func validateRuntimeCheckpointResult(result *runtimeBaselineResult, cell runtimeBenchmarkCell) error {
	if result.Scenario != cell.scenario || result.Broker != cell.broker ||
		result.Workload != cell.workload || result.Events != cell.size {
		return fmt.Errorf("result identity does not match cell %s", cell.key())
	}
	if result.Correctness != "OK" || result.Median.Correctness != "OK" {
		return fmt.Errorf("complete checkpoint result correctness = %q/%q, want OK/OK",
			result.Correctness, result.Median.Correctness)
	}
	if len(result.Runs) == 0 {
		return fmt.Errorf("complete checkpoint result has no measured runs")
	}
	for i, run := range result.Runs {
		if run.Correctness != "OK" {
			return fmt.Errorf("complete checkpoint run %d correctness = %q, want OK",
				i+1, run.Correctness)
		}
	}
	if result.InvocationsPerEvent < 1 {
		return fmt.Errorf("complete checkpoint invocationsPerEvent = %d, want >= 1",
			result.InvocationsPerEvent)
	}
	if result.ExpectedInvocations != int64(result.Events)*int64(result.InvocationsPerEvent) {
		return fmt.Errorf("complete checkpoint expectedInvocations = %d, want %d",
			result.ExpectedInvocations,
			int64(result.Events)*int64(result.InvocationsPerEvent))
	}
	return nil
}

func loadRuntimeCellCheckpoints(
	dir string, expected runtimeCheckpointRunMetadata,
) (runtimeCheckpointRecovery, error) {
	if strings.TrimSpace(dir) == "" {
		return runtimeCheckpointRecovery{}, fmt.Errorf("checkpoint directory is empty")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return runtimeCheckpointRecovery{}, nil
		}
		return runtimeCheckpointRecovery{}, fmt.Errorf("read checkpoint directory: %w", err)
	}
	results := make(map[string]runtimeScenarioResult)
	failures := make(map[string]runtimeBaselineFailure)
	var rejected []runtimeCheckpointRejection
	reject := func(file, reason string) {
		rejected = append(rejected, runtimeCheckpointRejection{File: file, Reason: reason})
	}
	for _, entry := range entries {
		if entry.IsDir() || strings.HasPrefix(entry.Name(), ".") ||
			filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			reject(entry.Name(), fmt.Sprintf("read checkpoint: %v", err))
			continue
		}
		var checkpoint runtimeCellCheckpoint
		if err := json.Unmarshal(data, &checkpoint); err != nil {
			reject(entry.Name(), fmt.Sprintf("decode checkpoint: %v", err))
			continue
		}
		if err := validateRuntimeCellCheckpoint(checkpoint, expected); err != nil {
			reject(entry.Name(), err.Error())
			continue
		}
		cell := runtimeCellForCheckpoint(checkpoint)
		if entry.Name() != runtimeCheckpointFileName(cell) {
			reject(entry.Name(), fmt.Sprintf("filename does not match cell %s", cell.key()))
			continue
		}
		key := cell.key()
		if _, exists := results[key]; exists {
			reject(entry.Name(), fmt.Sprintf("duplicate checkpoint for cell %s", key))
			continue
		}
		if _, exists := failures[key]; exists {
			reject(entry.Name(), fmt.Sprintf("duplicate checkpoint for cell %s", key))
			continue
		}
		switch checkpoint.Status {
		case runtimeCellCheckpointComplete:
			results[key] = runtimeScenarioResultFromBaseline(*checkpoint.Result)
		case runtimeCellCheckpointFailed:
			failures[key] = *checkpoint.Failure
		}
	}
	recovery := runtimeCheckpointRecovery{}
	for _, planned := range runtimeBenchmarkPlannedCells() {
		key := planned.key()
		if result, ok := results[key]; ok {
			recovery.Results = append(recovery.Results, result)
		}
		if failure, ok := failures[key]; ok {
			recovery.Failures = append(recovery.Failures, failure)
		}
	}
	sort.Slice(rejected, func(i, j int) bool {
		if rejected[i].File != rejected[j].File {
			return rejected[i].File < rejected[j].File
		}
		return rejected[i].Reason < rejected[j].Reason
	})
	recovery.Rejected = rejected
	return recovery, nil
}

func runtimeScenarioResultFromBaseline(result runtimeBaselineResult) runtimeScenarioResult {
	runs := make([]runtimeRunResult, 0, len(result.Runs))
	for _, measure := range result.Runs {
		runs = append(runs, runtimeRunResultFromBaselineMeasure(result, measure))
	}
	return runtimeScenarioResult{
		broker:        result.Broker,
		brokerVersion: result.BrokerVersion,
		scenario:      result.Scenario,
		workload:      result.Workload,
		profile:       result.Profile,
		topology:      result.Topology,
		size:          result.Events,
		workers:       result.Workers,
		handlersPerEv: result.InvocationsPerEvent,
		apps:          result.Apps,
		runtimeID:     result.RuntimeID,
		runtimeBase:   result.RuntimeBase,
		runtimeVer:    result.RuntimeVersion,
		runs:          runs,
		med:           runtimeRunResultFromBaselineMeasure(result, result.Median),
	}
}

func runtimeRunResultFromBaselineMeasure(
	result runtimeBaselineResult, measure runtimeBaselineMeasure,
) runtimeRunResult {
	return runtimeRunResult{
		broker:               result.Broker,
		scenario:             result.Scenario,
		workload:             result.Workload,
		profile:              result.Profile,
		topology:             result.Topology,
		size:                 result.Events,
		run:                  measure.Run,
		workers:              result.Workers,
		handlersPerEv:        result.InvocationsPerEvent,
		publishDur:           runtimeSecondsDuration(measure.PublishSeconds),
		execDur:              runtimeSecondsDuration(measure.ExecSeconds),
		settleDur:            runtimeSecondsDuration(measure.SettleSeconds),
		totalDur:             runtimeSecondsDuration(measure.TotalSeconds),
		pubRate:              measure.PublishEventsPerSecond,
		invRate:              measure.InvocationsPerSecond,
		settledRate:          measure.SettledEventsPerSecond,
		completedEv:          measure.CompletedEvents,
		completedInv:         measure.CompletedInvocations,
		eventP50:             runtimeMillisDuration(measure.EventLatencyP50Ms),
		eventP95:             runtimeMillisDuration(measure.EventLatencyP95Ms),
		eventP99:             runtimeMillisDuration(measure.EventLatencyP99Ms),
		handlerP50Ms:         measure.HandlerWorkP50Ms,
		handlerP95Ms:         measure.HandlerWorkP95Ms,
		handlerMeanMs:        measure.RelayHandlerMeanMs,
		workerCPU:            runtimeBaselineFloatValue(measure.RelayCPUSeconds),
		workerRSSPeak:        runtimeBaselineInt64Value(measure.RelayRSSPeakBytes),
		brokerCPU:            runtimeBaselineFloatValue(measure.BrokerCPUSeconds),
		brokerCPUMax:         runtimeBaselineFloatValue(measure.BrokerCPUMaxPercent),
		brokerMemPeak:        runtimeBaselineInt64Value(measure.BrokerMemoryPeakBytes),
		appCPU:               runtimeBaselineFloatValue(measure.AppCPUSeconds),
		appMemPeak:           runtimeBaselineInt64Value(measure.AppMemoryPeakBytes),
		appContainers:        runtimeBaselineIntValue(measure.AppContainers),
		failedInv:            measure.FailedInvocations,
		redisMessageReclaims: measure.RedisMessageReclaims,
		handlerRetries:       measure.HandlerRetries,
		unresolved:           measure.UnresolvedDeliveries,
		settlementText:       measure.SettlementDetail,
		timingIntervals:      measure.TimingIntervals,
		maxConcurrent:        runtimeBaselinePointerIntValue(measure.MaxConcurrent),
		overlapInvocations:   runtimeBaselinePointerIntValue(measure.OverlappingInvocations),
		overlapPairs:         runtimeBaselinePointerInt64Value(measure.OverlapPairs),
		orderDeviations:      measure.CallbackOrderVariants,
		correctness:          measure.Correctness,
	}
}

func runtimeSecondsDuration(value float64) time.Duration {
	return time.Duration(value * float64(time.Second))
}

func runtimeMillisDuration(value float64) time.Duration {
	return time.Duration(value * float64(time.Millisecond))
}

func runtimeBaselineFloatValue(value *float64) float64 {
	if value == nil {
		return -1
	}
	return *value
}

func runtimeBaselineInt64Value(value *int64) int64 {
	if value == nil {
		return -1
	}
	return *value
}

func runtimeBaselineIntValue(value *int) int {
	if value == nil {
		return -1
	}
	return *value
}

func runtimeBaselinePointerIntValue(value *int) int {
	if value == nil {
		return 0
	}
	return *value
}

func runtimeBaselinePointerInt64Value(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func runtimeCellFailureKey(failure runtimeBaselineFailure) string {
	if failure.Scenario != "" && failure.Broker != "" && failure.Workload != "" {
		return runtimeBenchmarkCell{
			scenario: failure.Scenario,
			broker:   failure.Broker,
			workload: failure.Workload,
			size:     failure.Size,
		}.key()
	}
	return fmt.Sprintf("%s|%s|%s|%s|%d|%s",
		failure.Stage, failure.Scenario, failure.Broker, failure.Workload,
		failure.Size, failure.Error)
}

func (s *runtimeBenchmarkRunState) reconcileCellCheckpoints() []error {
	if s == nil || s.checkpoints == nil {
		return nil
	}
	recovery, err := loadRuntimeCellCheckpoints(s.checkpoints.dir, s.checkpoints.metadata)
	if err != nil {
		s.recordFailure(runtimeBaselineFailure{
			Stage: "checkpoint",
			Error: "load cell checkpoints failed; see test output",
		})
		return []error{err}
	}
	existingResults := make(map[string]bool, len(s.results))
	for _, result := range s.results {
		key := runtimeBenchmarkCell{
			scenario: result.scenario, broker: result.broker,
			workload: result.workload, size: result.size,
		}.key()
		existingResults[key] = true
	}
	for _, result := range recovery.Results {
		key := runtimeBenchmarkCell{
			scenario: result.scenario, broker: result.broker,
			workload: result.workload, size: result.size,
		}.key()
		if existingResults[key] {
			continue
		}
		s.results = append(s.results, result)
		existingResults[key] = true
	}
	existingFailures := make(map[string]bool, len(s.failures))
	for _, failure := range s.failures {
		existingFailures[runtimeCellFailureKey(failure)] = true
	}
	for _, failure := range recovery.Failures {
		key := runtimeCellFailureKey(failure)
		if existingFailures[key] {
			continue
		}
		s.failures = append(s.failures, failure)
		existingFailures[key] = true
	}
	warnings := make([]error, 0, len(recovery.Rejected))
	for _, rejection := range recovery.Rejected {
		warnings = append(warnings, fmt.Errorf(
			"rejected cell checkpoint %s: %s", rejection.File, rejection.Reason))
	}
	return warnings
}

func writeRawRuntimeCellCheckpoint(t *testing.T, dir string, checkpoint runtimeCellCheckpoint) string {
	t.Helper()
	data, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatalf("marshal raw checkpoint: %v", err)
	}
	path := filepath.Join(dir, runtimeCheckpointFileName(runtimeCellForCheckpoint(checkpoint)))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create checkpoint dir: %v", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write raw checkpoint: %v", err)
	}
	return path
}

func runtimeTestCheckpointMetadata() runtimeCheckpointRunMetadata {
	return runtimeCheckpointRunMetadata{
		SchemaVersion: runtimeCheckpointSchemaVersion,
		Benchmark:     runtimeBaselineName,
		RunID:         "20261224T000000Z",
		Source: runtimeBaselineSource{
			Head:                "abc123",
			WorktreeFingerprint: "def456",
			Dirty:               true,
			FingerprintMethod:   runtimeSourceFingerprintMode,
		},
	}
}

func TestRuntimeCellCheckpointPersistenceAndRecovery(t *testing.T) {
	planned := runtimeBenchmarkPlannedCells()
	if len(planned) < 3 {
		t.Fatalf("planned cells = %d, want full matrix", len(planned))
	}
	runDir := t.TempDir()
	metadata := runtimeTestCheckpointMetadata()
	store := newRuntimeCheckpointStore(runDir, metadata)
	state := &runtimeBenchmarkRunState{checkpoints: store}
	passedCell := planned[0]
	failedCell := planned[1]
	unselectedCell := planned[2]

	passedResult := runtimeUnitCellResult(t, passedCell, "OK")
	if err := recordRuntimeCellOutcome(
		state, passedCell, nil, true, true, passedResult, nil); err != nil {
		t.Fatalf("record passed outcome: %v", err)
	}
	checkpointPath := filepath.Join(store.dir, runtimeCheckpointFileName(passedCell))
	raw, err := os.ReadFile(checkpointPath)
	if err != nil {
		t.Fatalf("read persisted checkpoint immediately after outcome: %v", err)
	}
	var persisted runtimeCellCheckpoint
	if err := json.Unmarshal(raw, &persisted); err != nil {
		t.Fatalf("decode persisted checkpoint: %v", err)
	}
	if persisted.SchemaVersion != runtimeCheckpointSchemaVersion ||
		persisted.Benchmark != runtimeBaselineName ||
		persisted.RunID != metadata.RunID ||
		persisted.Source != metadata.Source {
		t.Fatalf("checkpoint run metadata = %+v, want %+v", persisted, metadata)
	}
	if persisted.Scenario != passedCell.scenario ||
		persisted.Broker != passedCell.broker ||
		persisted.Workload != passedCell.workload ||
		persisted.Events != passedCell.size ||
		persisted.Subtest != passedCell.subtestName() ||
		persisted.Status != runtimeCellCheckpointComplete ||
		persisted.Result == nil || persisted.Failure != nil {
		t.Fatalf("persisted passed checkpoint = %+v", persisted)
	}

	beforeUnselected, err := os.ReadDir(store.dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := recordRuntimeCellOutcome(
		state, unselectedCell, nil, false, true, runtimeScenarioResult{}, nil); err != nil {
		t.Fatalf("record unselected outcome: %v", err)
	}
	afterUnselected, err := os.ReadDir(store.dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterUnselected) != len(beforeUnselected) {
		t.Fatalf("unselected cell wrote a checkpoint: before=%d after=%d",
			len(beforeUnselected), len(afterUnselected))
	}

	failedResult := runtimeUnitCellResult(t, failedCell, "FAIL")
	if err := recordRuntimeCellOutcome(
		state, failedCell, nil, true, false, failedResult,
		fmt.Errorf("timed out waiting for callbacks")); err != nil {
		t.Fatalf("record failed outcome: %v", err)
	}
	failedCheckpointPath := filepath.Join(store.dir, runtimeCheckpointFileName(failedCell))
	failedRaw, err := os.ReadFile(failedCheckpointPath)
	if err != nil {
		t.Fatalf("read failed checkpoint: %v", err)
	}
	var failedCheckpoint runtimeCellCheckpoint
	if err := json.Unmarshal(failedRaw, &failedCheckpoint); err != nil {
		t.Fatalf("decode failed checkpoint: %v", err)
	}
	if failedCheckpoint.Status != runtimeCellCheckpointFailed ||
		failedCheckpoint.Result != nil ||
		failedCheckpoint.Failure == nil ||
		failedCheckpoint.Failure.Scenario != failedCell.scenario ||
		failedCheckpoint.Failure.Broker != failedCell.broker ||
		failedCheckpoint.Failure.Workload != failedCell.workload ||
		failedCheckpoint.Failure.Size != failedCell.size {
		t.Fatalf("persisted failed checkpoint = %+v", failedCheckpoint)
	}

	recovery, err := loadRuntimeCellCheckpoints(store.dir, metadata)
	if err != nil {
		t.Fatalf("load checkpoints: %v", err)
	}
	if len(recovery.Rejected) != 0 {
		t.Fatalf("rejected checkpoints = %+v", recovery.Rejected)
	}
	if len(recovery.Results) != 1 ||
		recovery.Results[0].scenario != passedCell.scenario ||
		recovery.Results[0].broker != passedCell.broker ||
		recovery.Results[0].workload != passedCell.workload ||
		recovery.Results[0].size != passedCell.size {
		t.Fatalf("recovered results = %+v, want only %s", recovery.Results, passedCell.key())
	}
	if len(recovery.Failures) != 1 ||
		recovery.Failures[0].Scenario != failedCell.scenario ||
		recovery.Failures[0].Broker != failedCell.broker ||
		recovery.Failures[0].Workload != failedCell.workload ||
		recovery.Failures[0].Size != failedCell.size {
		t.Fatalf("recovered failures = %+v, want %s", recovery.Failures, failedCell.key())
	}

	// Simulate loss of the in-memory outcomes and recover them from the run's
	// checkpoints before building the final manifest.
	state.results = nil
	state.failures = nil
	if warnings := state.reconcileCellCheckpoints(); len(warnings) != 0 {
		t.Fatalf("reconcile warnings: %v", warnings)
	}
	if warnings := state.reconcileCellCheckpoints(); len(warnings) != 0 {
		t.Fatalf("repeat reconcile warnings: %v", warnings)
	}
	if len(state.results) != 1 || len(state.failures) != 1 {
		t.Fatalf("reconciled state = %d results, %d failures; want 1 and 1",
			len(state.results), len(state.failures))
	}
	info := runtimeReportInfo{isolatedRuns: runtimeBenchmarkIsolatedRuns}
	doc := buildRuntimeBaselineDocument(state.results, info, state.failures)
	if doc.Complete || doc.Status != "incomplete" ||
		doc.CompletedCells != 1 ||
		doc.ExpectedCells != len(planned) {
		t.Fatalf("recovered document status=%q complete=%t completed=%d/%d",
			doc.Status, doc.Complete, doc.CompletedCells, doc.ExpectedCells)
	}
	if len(doc.Results) != 1 || doc.Results[0].Scenario != passedCell.scenario ||
		doc.Results[0].Broker != passedCell.broker ||
		doc.Results[0].Workload != passedCell.workload ||
		doc.Results[0].Events != passedCell.size ||
		doc.Results[0].Correctness != "OK" {
		t.Fatalf("recovered document results = %+v", doc.Results)
	}
	for _, cell := range doc.Cells {
		switch {
		case cell.Scenario == passedCell.scenario && cell.Broker == passedCell.broker &&
			cell.Workload == passedCell.workload && cell.Size == passedCell.size:
			if cell.Status != "complete" {
				t.Fatalf("recovered passed cell status = %q, want complete", cell.Status)
			}
		case cell.Scenario == failedCell.scenario && cell.Broker == failedCell.broker &&
			cell.Workload == failedCell.workload && cell.Size == failedCell.size:
			if cell.Status != "failed" {
				t.Fatalf("recovered failed cell status = %q, want failed", cell.Status)
			}
		case cell.Status == "complete":
			t.Fatalf("unselected cell marked complete: %+v", cell)
		}
	}
	resultsPath := filepath.Join(runDir, runtimeResultsFileName)
	summaryPath := filepath.Join(runDir, runtimeSummaryFileName)
	if _, _, err := writeRuntimeBaselineArtifacts(
		resultsPath, doc,
		renderRuntimeSummary(state.results, info, doc),
	); err != nil {
		t.Fatalf("write recovered artifacts: %v", err)
	}
	written, err := os.ReadFile(resultsPath)
	if err != nil {
		t.Fatal(err)
	}
	var decoded runtimeBaselineDocument
	if err := json.Unmarshal(written, &decoded); err != nil {
		t.Fatalf("decode recovered results.json: %v", err)
	}
	if decoded.Complete || decoded.CompletedCells != 1 ||
		decoded.ExpectedCells != len(planned) || len(decoded.Results) != 1 ||
		len(decoded.Failures) != 1 {
		t.Fatalf("written recovered document = %+v", decoded)
	}
	summary, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(summary), "Status: `incomplete`") ||
		strings.Contains(string(summary), "All planned cells report correctness") {
		t.Fatalf("recovered summary misreported completeness:\n%s", summary)
	}
}

func TestRuntimeCellCheckpointRejectsInvalidAndFailedMeasurements(t *testing.T) {
	planned := runtimeBenchmarkPlannedCells()
	cell := planned[0]
	metadata := runtimeTestCheckpointMetadata()
	validResult := runtimeBaselineResultFromScenario(runtimeUnitCellResult(t, cell, "OK"))
	validComplete := runtimeCellCheckpoint{
		SchemaVersion: runtimeCheckpointSchemaVersion,
		Benchmark:     runtimeBaselineName,
		RunID:         metadata.RunID,
		Source:        metadata.Source,
		Scenario:      cell.scenario,
		Broker:        cell.broker,
		Workload:      cell.workload,
		Events:        cell.size,
		Subtest:       cell.subtestName(),
		Status:        runtimeCellCheckpointComplete,
		Result:        &validResult,
	}
	validFailure := runtimeBaselineFailure{
		Scenario: cell.scenario,
		Broker:   cell.broker,
		Workload: cell.workload,
		Size:     cell.size,
		Stage:    "cell",
		Error:    "cell failed",
	}
	validFailed := runtimeCellCheckpoint{
		SchemaVersion: runtimeCheckpointSchemaVersion,
		Benchmark:     runtimeBaselineName,
		RunID:         metadata.RunID,
		Source:        metadata.Source,
		Scenario:      cell.scenario,
		Broker:        cell.broker,
		Workload:      cell.workload,
		Events:        cell.size,
		Subtest:       cell.subtestName(),
		Status:        runtimeCellCheckpointFailed,
		Failure:       &validFailure,
	}

	cases := []struct {
		name   string
		mutate func(runtimeCellCheckpoint) runtimeCellCheckpoint
	}{
		{
			name: "wrong schema version",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				cp.SchemaVersion++
				return cp
			},
		},
		{
			name: "wrong run id",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				cp.RunID = "20261224T000001Z"
				return cp
			},
		},
		{
			name: "wrong source fingerprint",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				cp.Source.WorktreeFingerprint = "changed"
				return cp
			},
		},
		{
			name: "unknown cell",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				cp.Scenario = "unknown-scenario"
				return cp
			},
		},
		{
			name: "subtest mismatch",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				cp.Subtest = "redis_wrong"
				return cp
			},
		},
		{
			name: "complete without result",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				cp.Result = nil
				return cp
			},
		},
		{
			name: "complete with failed result",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				result := *cp.Result
				result.Correctness = "FAIL"
				cp.Result = &result
				return cp
			},
		},
		{
			name: "complete with failed median",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				result := *cp.Result
				result.Median.Correctness = "FAIL"
				cp.Result = &result
				return cp
			},
		},
		{
			name: "complete with failed run",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				result := *cp.Result
				runs := append([]runtimeBaselineMeasure(nil), result.Runs...)
				runs[0].Correctness = "FAIL"
				result.Runs = runs
				cp.Result = &result
				return cp
			},
		},
		{
			name: "complete without runs",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				result := *cp.Result
				result.Runs = nil
				cp.Result = &result
				return cp
			},
		},
		{
			name: "complete with mismatched result cell",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				result := *cp.Result
				result.Broker = "nats"
				cp.Result = &result
				return cp
			},
		},
		{
			name: "failed with measurement result",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				cp.Status = runtimeCellCheckpointFailed
				cp.Result = &validResult
				cp.Failure = &validFailure
				return cp
			},
		},
		{
			name: "failed without failure",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				cp.Status = runtimeCellCheckpointFailed
				cp.Result = nil
				cp.Failure = nil
				return cp
			},
		},
		{
			name: "failed with mismatched failure cell",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				cp.Status = runtimeCellCheckpointFailed
				cp.Result = nil
				failure := validFailure
				failure.Broker = "nats"
				cp.Failure = &failure
				return cp
			},
		},
		{
			name: "unknown status",
			mutate: func(cp runtimeCellCheckpoint) runtimeCellCheckpoint {
				cp.Status = "partial"
				return cp
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), runtimeCheckpointDirName)
			checkpoint := tc.mutate(validComplete)
			writeRawRuntimeCellCheckpoint(t, dir, checkpoint)
			recovery, err := loadRuntimeCellCheckpoints(dir, metadata)
			if err != nil {
				t.Fatalf("load invalid checkpoints: %v", err)
			}
			if len(recovery.Results) != 0 || len(recovery.Failures) != 0 {
				t.Fatalf("invalid checkpoint recovered results=%+v failures=%+v",
					recovery.Results, recovery.Failures)
			}
			if len(recovery.Rejected) != 1 {
				t.Fatalf("rejected = %+v, want 1", recovery.Rejected)
			}
		})
	}

	t.Run("malformed json", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), runtimeCheckpointDirName)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, runtimeCheckpointFileName(cell))
		if err := os.WriteFile(path, []byte("{not-json"), 0o644); err != nil {
			t.Fatal(err)
		}
		recovery, err := loadRuntimeCellCheckpoints(dir, metadata)
		if err != nil {
			t.Fatalf("load malformed checkpoint: %v", err)
		}
		if len(recovery.Results) != 0 || len(recovery.Rejected) != 1 {
			t.Fatalf("malformed checkpoint recovery = %+v", recovery)
		}
	})

	t.Run("filename mismatch", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), runtimeCheckpointDirName)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(validComplete)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(
			filepath.Join(dir, "cell-mismatched.json"), data, 0o644); err != nil {
			t.Fatal(err)
		}
		recovery, err := loadRuntimeCellCheckpoints(dir, metadata)
		if err != nil {
			t.Fatalf("load mismatched checkpoint: %v", err)
		}
		if len(recovery.Results) != 0 || len(recovery.Rejected) != 1 {
			t.Fatalf("mismatched checkpoint recovery = %+v", recovery)
		}
	})

	t.Run("valid failed checkpoint is a failure only", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), runtimeCheckpointDirName)
		writeRawRuntimeCellCheckpoint(t, dir, validFailed)
		recovery, err := loadRuntimeCellCheckpoints(dir, metadata)
		if err != nil {
			t.Fatalf("load failed checkpoint: %v", err)
		}
		if len(recovery.Results) != 0 || len(recovery.Failures) != 1 ||
			len(recovery.Rejected) != 0 {
			t.Fatalf("failed checkpoint recovery = %+v", recovery)
		}
		info := runtimeReportInfo{isolatedRuns: runtimeBenchmarkIsolatedRuns}
		doc := buildRuntimeBaselineDocument(nil, info, recovery.Failures)
		if doc.Complete || doc.CompletedCells != 0 {
			t.Fatalf("failed checkpoint counted as completed: %+v", doc)
		}
		status := ""
		for _, reported := range doc.Cells {
			if reported.Scenario == cell.scenario && reported.Broker == cell.broker &&
				reported.Workload == cell.workload && reported.Size == cell.size {
				status = reported.Status
			}
		}
		if status != "failed" {
			t.Fatalf("failed checkpoint cell status = %q, want failed", status)
		}
	})

	t.Run("valid complete checkpoint round trip", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), runtimeCheckpointDirName)
		writeRawRuntimeCellCheckpoint(t, dir, validComplete)
		recovery, err := loadRuntimeCellCheckpoints(dir, metadata)
		if err != nil {
			t.Fatalf("load complete checkpoint: %v", err)
		}
		if len(recovery.Results) != 1 || len(recovery.Failures) != 0 ||
			len(recovery.Rejected) != 0 {
			t.Fatalf("complete checkpoint recovery = %+v", recovery)
		}
		info := runtimeReportInfo{isolatedRuns: runtimeBenchmarkIsolatedRuns}
		doc := buildRuntimeBaselineDocument(recovery.Results, info, nil)
		if doc.Complete || doc.CompletedCells != 1 {
			t.Fatalf("single checkpoint document = %+v", doc)
		}
		if len(doc.Results) != 1 ||
			doc.Results[0].Scenario != cell.scenario ||
			doc.Results[0].Broker != cell.broker ||
			doc.Results[0].Workload != cell.workload ||
			doc.Results[0].Events != cell.size ||
			doc.Results[0].Correctness != "OK" {
			t.Fatalf("round-tripped result = %+v", doc.Results)
		}
	})

	t.Run("checkpoint directory missing is empty", func(t *testing.T) {
		recovery, err := loadRuntimeCellCheckpoints(
			filepath.Join(t.TempDir(), runtimeCheckpointDirName), metadata)
		if err != nil {
			t.Fatalf("load missing checkpoint directory: %v", err)
		}
		if len(recovery.Results) != 0 || len(recovery.Failures) != 0 ||
			len(recovery.Rejected) != 0 {
			t.Fatalf("missing directory recovery = %+v", recovery)
		}
	})
}

func TestRuntimeCellCorrectnessFailureRecordedAndDeduplicated(t *testing.T) {
	cell := runtimeBenchmarkPlannedCells()[0]
	runDir := t.TempDir()
	metadata := runtimeTestCheckpointMetadata()
	store := newRuntimeCheckpointStore(runDir, metadata)
	state := &runtimeBenchmarkRunState{checkpoints: store}
	failedResult := runtimeUnitCellResult(t, cell, "FAIL")
	if err := recordRuntimeCellOutcome(
		state, cell, nil, true, true, failedResult, nil); err == nil {
		t.Fatal("non-OK correctness outcome was silently successful")
	}
	if len(state.results) != 1 || len(state.failures) != 1 {
		t.Fatalf("failed correctness state = %d results, %d failures; want 1 and 1",
			len(state.results), len(state.failures))
	}
	failure := state.failures[0]
	if failure.Stage != "cell" || failure.Scenario != cell.scenario ||
		failure.Broker != cell.broker || failure.Workload != cell.workload ||
		failure.Size != cell.size {
		t.Fatalf("failed correctness failure = %+v, want cell %s", failure, cell.key())
	}
	recovery, err := loadRuntimeCellCheckpoints(store.dir, metadata)
	if err != nil {
		t.Fatalf("load failed correctness checkpoint: %v", err)
	}
	if len(recovery.Results) != 0 || len(recovery.Failures) != 1 ||
		len(recovery.Rejected) != 0 {
		t.Fatalf("failed correctness checkpoint recovery = %+v", recovery)
	}
	if warnings := state.reconcileCellCheckpoints(); len(warnings) != 0 {
		t.Fatalf("reconcile warnings: %v", warnings)
	}
	if len(state.results) != 1 || len(state.failures) != 1 {
		t.Fatalf("reconcile duplicated failed correctness state: %d results, %d failures",
			len(state.results), len(state.failures))
	}

	driftedFailure := runtimeBaselineFailure{
		Scenario: cell.scenario,
		Broker:   cell.broker,
		Workload: cell.workload,
		Size:     cell.size,
		Stage:    "cell",
		Error:    "different diagnostic after round trip",
	}
	writeRawRuntimeCellCheckpoint(t, store.dir, runtimeCellCheckpoint{
		SchemaVersion: runtimeCheckpointSchemaVersion,
		Benchmark:     runtimeBaselineName,
		RunID:         metadata.RunID,
		Source:        metadata.Source,
		Scenario:      cell.scenario,
		Broker:        cell.broker,
		Workload:      cell.workload,
		Events:        cell.size,
		Subtest:       cell.subtestName(),
		Status:        runtimeCellCheckpointFailed,
		Failure:       &driftedFailure,
	})
	if warnings := state.reconcileCellCheckpoints(); len(warnings) != 0 {
		t.Fatalf("reconcile drifted warnings: %v", warnings)
	}
	if len(state.failures) != 1 || state.failures[0].Error != failure.Error {
		t.Fatalf("reconcile added duplicate cell failure: %+v", state.failures)
	}
}

func TestRuntimeCellCheckpointWriteFailureMarksCellFailed(t *testing.T) {
	planned := runtimeBenchmarkPlannedCells()
	cell := planned[0]
	runDir := t.TempDir()
	if err := os.WriteFile(
		filepath.Join(runDir, runtimeCheckpointDirName), []byte("blocked"), 0o644); err != nil {
		t.Fatalf("create blocking checkpoint path: %v", err)
	}
	state := &runtimeBenchmarkRunState{
		checkpoints: newRuntimeCheckpointStore(runDir, runtimeTestCheckpointMetadata()),
	}
	result := runtimeUnitCellResult(t, cell, "OK")
	if err := recordRuntimeCellOutcome(
		state, cell, nil, true, true, result, nil); err == nil {
		t.Fatal("checkpoint write failure was not reported")
	}
	if len(state.results) != 1 || len(state.failures) != 1 {
		t.Fatalf("checkpoint failure state = %d results, %d failures; want 1 and 1",
			len(state.results), len(state.failures))
	}
	failure := state.failures[0]
	if failure.Stage != "checkpoint" ||
		failure.Scenario != cell.scenario ||
		failure.Broker != cell.broker ||
		failure.Workload != cell.workload ||
		failure.Size != cell.size ||
		strings.Contains(failure.Error, runDir) {
		t.Fatalf("checkpoint failure = %+v", failure)
	}
	info := runtimeReportInfo{isolatedRuns: runtimeBenchmarkIsolatedRuns}
	doc := buildRuntimeBaselineDocument(state.results, info, state.failures)
	if doc.Complete || doc.CompletedCells != 0 {
		t.Fatalf("unpersisted cell counted complete: %+v", doc)
	}
	status := ""
	for _, reported := range doc.Cells {
		if reported.Scenario == cell.scenario && reported.Broker == cell.broker &&
			reported.Workload == cell.workload && reported.Size == cell.size {
			status = reported.Status
		}
	}
	if status != "failed" {
		t.Fatalf("unpersisted cell status = %q, want failed", status)
	}
}

func TestRuntimeCellWhitespaceErrorNormalizedBeforeCheckpoint(t *testing.T) {
	cell := runtimeBenchmarkPlannedCells()[0]
	const fallback = "runtime benchmark failed; see test output"

	directState := &runtimeBenchmarkRunState{}
	directFailure := directState.recordCellFailure(cell, errors.New(" \t\n "), nil)
	if directFailure.Error != fallback || len(directState.failures) != 1 ||
		directState.failures[0] != directFailure {
		t.Fatalf("recorded cell failure = %+v, want normalized %q",
			directFailure, fallback)
	}

	runDir := t.TempDir()
	metadata := runtimeTestCheckpointMetadata()
	store := newRuntimeCheckpointStore(runDir, metadata)
	state := &runtimeBenchmarkRunState{checkpoints: store}
	if err := recordRuntimeCellOutcome(
		state, cell, nil, true, false, runtimeScenarioResult{},
		errors.New(" \t\n ")); err != nil {
		t.Fatalf("whitespace-only cell error failed checkpoint persistence: %v", err)
	}
	if len(state.results) != 0 || len(state.failures) != 1 {
		t.Fatalf("whitespace-only state = %d results, %d failures; want 0 and 1",
			len(state.results), len(state.failures))
	}
	failure := state.failures[0]
	if failure.Stage != "cell" || failure.Error != fallback ||
		failure.Scenario != cell.scenario || failure.Broker != cell.broker ||
		failure.Workload != cell.workload || failure.Size != cell.size {
		t.Fatalf("whitespace-only failure = %+v, want cell-stage %q", failure, fallback)
	}
	recovery, err := loadRuntimeCellCheckpoints(store.dir, metadata)
	if err != nil {
		t.Fatalf("load whitespace-only checkpoint: %v", err)
	}
	if len(recovery.Results) != 0 || len(recovery.Failures) != 1 ||
		len(recovery.Rejected) != 0 || recovery.Failures[0].Error != fallback {
		t.Fatalf("whitespace-only checkpoint recovery = %+v", recovery)
	}
	if warnings := state.reconcileCellCheckpoints(); len(warnings) != 0 {
		t.Fatalf("whitespace-only reconcile warnings: %v", warnings)
	}
	if len(state.failures) != 1 || state.failures[0] != failure {
		t.Fatalf("whitespace-only reconcile duplicated failure: %+v", state.failures)
	}
}

func TestRuntimeCellCheckpointWriterRejectsFailedMeasurement(t *testing.T) {
	planned := runtimeBenchmarkPlannedCells()
	cell := planned[0]
	runDir := t.TempDir()
	metadata := runtimeTestCheckpointMetadata()
	store := newRuntimeCheckpointStore(runDir, metadata)
	failedResult := runtimeBaselineResultFromScenario(runtimeUnitCellResult(t, cell, "FAIL"))
	if err := store.writeCell(
		cell, runtimeCellCheckpointComplete, &failedResult, nil); err == nil {
		t.Fatal("writer accepted a failed measurement as a complete checkpoint")
	}
	if _, err := os.Stat(filepath.Join(store.dir, runtimeCheckpointFileName(cell))); !os.IsNotExist(err) {
		t.Fatalf("rejected checkpoint file exists or stat failed: %v", err)
	}
}
