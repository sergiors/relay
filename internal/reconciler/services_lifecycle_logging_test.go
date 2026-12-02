//go:build !integration && !e2e

package reconciler

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"

	"relay/internal/app"
	"relay/internal/runtime"
	"relay/internal/testutil"
)

// lifecycleLogHarness builds a ServiceReconciler that writes structured DEBUG
// records into a synchronous buffer, so assertions can inspect every phase of
// one pass.
func lifecycleLogHarness(docker Docker) (*ServiceReconciler, *testutil.SyncBuffer) {
	var logs testutil.SyncBuffer
	logger := slog.New(slog.NewJSONHandler(&logs,
		&slog.HandlerOptions{Level: slog.LevelDebug}))
	return NewServiceReconciler(docker, nil, logger, testReconcileTimeout), &logs
}

func recordsByMessage(records []deploymentLogRecord, msg string) []deploymentLogRecord {
	var out []deploymentLogRecord
	for _, record := range records {
		if record.Msg == msg {
			out = append(out, record)
		}
	}
	return out
}

func lifecycleHealthTemplate() *app.Template {
	return serviceTemplate("nodejs24.x", app.Service{
		Name: "service.js", Entrypoint: "service.js", Port: 80, Replicas: 1,
		Healthcheck: testServiceHealthcheck(time.Second),
	})
}

func runningHealthStep(health container.HealthStatus) probeStep {
	return probeStep{obs: runtime.ServiceHealthObservation{
		State: container.StateRunning, Health: health, StartedAt: time.Now(),
	}}
}

// A candidate's lifecycle is reported phase by phase: creation while it waits
// for health, readiness plus exactly one durable promotion once it passes the
// final revalidation, and nothing at all on a later no-op pass or on a fresh
// worker that loaded the committed marker at startup.
func TestServiceCandidateLifecycleLogsDistinguishCreatedReadyAndCommitted(t *testing.T) {
	f := newFakeDocker()
	pd := newProbeDocker(f)
	f.startGate = func(id string, _ runtime.ServiceSpec, _ int) {
		f.setHealth(id, container.Starting)
	}
	c, logs := lifecycleLogHarness(pd)
	tmpl := lifecycleHealthTemplate()

	if result := c.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil); !result.Pending() {
		t.Fatalf("first pass = %+v, want pending while the candidate starts", result)
	}
	records := deploymentLogRecords(t, logs)
	created := recordsByMessage(records, "Service: candidate created")
	if len(created) != 1 || created[0].Level != "DEBUG" {
		t.Fatalf("created records = %+v, want one DEBUG Service: candidate created",
			created)
	}
	for key, want := range map[string]any{
		"app": "fn", "service": "service.js", "replica": float64(0),
		"container": "id-1", "attempt": float64(1), "outcome": "pending",
	} {
		if got := created[0].raw[key]; got != want {
			t.Errorf("created %s = %v, want %v", key, got, want)
		}
	}
	if generation, _ := created[0].raw["generation"].(string); generation == "" {
		t.Error("created record lost the desired generation")
	}
	if got := recordsByMessage(records, "Service: candidate ready"); len(got) != 0 {
		t.Fatalf("starting candidate logged readiness: %+v", got)
	}
	if got := recordsByMessage(records, "Service: candidate committed"); len(got) != 0 {
		t.Fatalf("unready candidate logged a promotion: %+v", got)
	}
	pending := deploymentRecord(records, "Service: convergence pending")
	if pending == nil || pending.Level != "INFO" {
		t.Fatalf("pending summary = %+v, want INFO", pending)
	}
	if pending.raw["candidates"] != float64(1) || pending.raw["committed"] != float64(0) {
		t.Errorf("pending summary candidates/committed = %v/%v, want 1/0",
			pending.raw["candidates"], pending.raw["committed"])
	}
	if _, ok := pending.raw["next_observation_at"]; !ok {
		t.Error("pending summary lost its soft next observation wake")
	}
	if _, ok := pending.raw["retry_not_before"]; ok {
		t.Error("a still-starting candidate must not report a hard retry window")
	}

	f.setHealth("id-1", container.Healthy)
	before := len(records)
	if result := c.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil); result.Pending() || result.Err != nil {
		t.Fatalf("second pass = %+v, want terminal adoption", result)
	}
	second := deploymentLogRecords(t, logs)[before:]
	ready := recordsByMessage(second, "Service: candidate ready")
	if len(ready) != 1 || ready[0].Level != "DEBUG" {
		t.Fatalf("ready records = %+v, want one DEBUG Service: candidate ready", ready)
	}
	committed := recordsByMessage(second, "Service: candidate committed")
	if len(committed) != 1 || committed[0].Level != "INFO" {
		t.Fatalf("committed records = %+v, want one INFO Service: candidate committed",
			committed)
	}
	for key, want := range map[string]any{
		"container": "id-1", "attempt": float64(1), "outcome": "committed",
	} {
		if got := committed[0].raw[key]; got != want {
			t.Errorf("committed %s = %v, want %v", key, got, want)
		}
	}
	if committed[0].raw["generation"] != created[0].raw["generation"] {
		t.Errorf("committed generation = %v, want the created generation %v",
			committed[0].raw["generation"], created[0].raw["generation"])
	}
	summary := deploymentRecord(second, "Service: unchanged")
	if summary == nil || summary.Level != "DEBUG" {
		t.Fatalf("adopted summary = %+v, want DEBUG Service: unchanged", summary)
	}
	if summary.raw["committed"] != float64(1) {
		t.Errorf("adoption transitions committed = %v, want 1: committed counts "+
			"durable promotions, not new containers", summary.raw["committed"])
	}

	// A restarted worker loads the committed marker: the replica is already
	// active, so neither a readiness observation nor a promotion is replayed.
	recovered, recoveredLogs := lifecycleLogHarness(pd)
	if result := recovered.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil); result.Pending() || result.Err != nil {
		t.Fatalf("recovery pass = %+v, want terminal convergence", result)
	}
	third := deploymentLogRecords(t, recoveredLogs)
	if got := recordsByMessage(third, "Service: candidate committed"); len(got) != 0 {
		t.Fatalf("recovery duplicated the promotion: %+v", got)
	}
	if got := recordsByMessage(third, "Service: candidate ready"); len(got) != 0 {
		t.Fatalf("recovery replayed readiness: %+v", got)
	}
	if got := recordsByMessage(third, "Service: candidate created"); len(got) != 0 {
		t.Fatalf("recovery replayed creation: %+v", got)
	}
	unchanged := deploymentRecord(third, "Service: unchanged")
	if unchanged == nil || unchanged.raw["committed"] != float64(0) {
		t.Fatalf("recovery summary = %+v, want committed=0", unchanged)
	}
}

// A failed committed-marker write leaves the replica pending with an explicit
// error and emits no promotion even though readiness succeeded. The retry after
// the marker store recovers promotes it exactly once.
func TestServiceCandidateCommitLogWaitsForDurableMarker(t *testing.T) {
	f := newFakeDocker()
	pd := newProbeDocker(f)
	pd.mu.Lock()
	pd.failWriteIf = func(state runtime.ServiceConvergenceState) bool {
		return state.CommittedContainerID != ""
	}
	pd.mu.Unlock()
	c, logs := lifecycleLogHarness(pd)
	tmpl := lifecycleHealthTemplate()

	result := c.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil)
	if !result.Pending() || result.Err == nil {
		t.Fatalf("result = %+v, want pending carrying the marker write failure", result)
	}
	records := deploymentLogRecords(t, logs)
	if got := recordsByMessage(records, "Service: candidate ready"); len(got) != 1 {
		t.Fatalf("ready records = %+v, want readiness observed before the write", got)
	}
	if got := recordsByMessage(records, "Service: candidate committed"); len(got) != 0 {
		t.Fatalf("failed marker write logged a promotion: %+v", got)
	}
	pending := deploymentRecord(records, "Service: convergence pending with errors")
	if pending == nil || pending.Level != "WARN" || pending.raw["committed"] != float64(0) {
		t.Fatalf("pending summary = %+v, want WARN with committed=0", pending)
	}

	pd.mu.Lock()
	pd.failWriteIf = nil
	pd.mu.Unlock()
	recovered, recoveredLogs := lifecycleLogHarness(pd)
	if result := recovered.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil); result.Pending() || result.Err != nil {
		t.Fatalf("recovery pass = %+v, want terminal convergence", result)
	}
	after := deploymentLogRecords(t, recoveredLogs)
	committed := recordsByMessage(after, "Service: candidate committed")
	if len(committed) != 1 || committed[0].Level != "INFO" {
		t.Fatalf("committed records after recovery = %+v, want exactly one INFO promotion",
			committed)
	}
	unchanged := deploymentRecord(after, "Service: unchanged")
	if unchanged == nil || unchanged.raw["committed"] != float64(1) {
		t.Fatalf("recovery summary = %+v, want committed=1", unchanged)
	}
}

// A candidate that passed its post-start probe but fails the final readiness
// revalidation is never reported as ready or promoted; the pass stays pending
// with the bounded retry window and keeps observing it.
func TestServiceCandidateReadinessFailureLogsNoPromotion(t *testing.T) {
	f := newFakeDocker()
	pd := newProbeDocker(f)
	pd.script("id-1",
		runningHealthStep(container.Healthy),
		runningHealthStep(container.Unhealthy),
	)
	c, logs := lifecycleLogHarness(pd)

	result := c.ApplyResult(context.Background(), "fn", lifecycleHealthTemplate(), "img-1", nil, nil)
	if !result.Pending() {
		t.Fatalf("result = %+v, want pending after the final revalidation failed", result)
	}
	records := deploymentLogRecords(t, logs)
	if got := recordsByMessage(records, "Service: candidate created"); len(got) != 1 {
		t.Fatalf("created records = %+v, want exactly one creation", got)
	}
	if got := recordsByMessage(records, "Service: candidate ready"); len(got) != 0 {
		t.Fatalf("readiness was logged for a refused candidate: %+v", got)
	}
	if got := recordsByMessage(records, "Service: candidate committed"); len(got) != 0 {
		t.Fatalf("refused candidate logged a promotion: %+v", got)
	}
	pending := deploymentRecord(records, "Service: convergence pending")
	if pending == nil || pending.raw["committed"] != float64(0) ||
		pending.raw["candidates"] != float64(1) {
		t.Fatalf("pending summary = %+v, want candidates=1 committed=0", pending)
	}
	if _, ok := pending.raw["retry_not_before"]; !ok {
		t.Error("failed final revalidation lost its hard retry window")
	}
}

// Cleanup of an obsolete generation is reported separately from the durable
// commitment that authorized it: the committed active replica is not promoted
// again, and stopping the stale generation emits its own Debug event.
func TestServiceCandidateCleanupLogsStaleGenerationRemoval(t *testing.T) {
	f := newFakeDocker()
	md := newMarkerStoreDocker(f)
	c, logs := lifecycleLogHarness(md)
	tmpl := lifecycleHealthTemplate()

	if result := c.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil); result.Err != nil {
		t.Fatalf("initial apply: %v", result.Err)
	}

	oldProbe := testServiceHealthcheck(time.Second)
	oldProbe.Path = "/old"
	f.mu.Lock()
	f.ctrs["stale-1"] = &fakeContainer{
		id: "stale-1", appName: "fn", entrypoint: "service.js",
		image: "img-1", port: 80, replica: 0, state: container.StateRunning,
		healthcheck:            runtime.ServiceHealthcheckLabel(oldProbe),
		health:                 container.Healthy,
		environmentFingerprint: serviceEnvironmentFingerprint(80),
		resources:              serviceResources(),
		createdAt:              time.Now(), startedAt: time.Now(),
		nodeID: defaultFakeNodeID,
	}
	f.mu.Unlock()

	before := len(deploymentLogRecords(t, logs))
	if result := c.ApplyResult(context.Background(), "fn", tmpl, "img-1", nil, nil); result.Err != nil {
		t.Fatalf("cleanup apply: %v", result.Err)
	}
	records := deploymentLogRecords(t, logs)[before:]
	cleanup := recordsByMessage(records, "Service: stopped stale generations")
	if len(cleanup) != 1 || cleanup[0].Level != "DEBUG" ||
		cleanup[0].raw["count"] != float64(1) {
		t.Fatalf("cleanup records = %+v, want one DEBUG stop of one stale generation",
			cleanup)
	}
	if got := recordsByMessage(records, "Service: candidate committed"); len(got) != 0 {
		t.Fatalf("cleanup of an obsolete generation logged a promotion: %+v", got)
	}
	summary := deploymentRecord(records, "Service: reconciled")
	if summary == nil || summary.raw["stopped"] != float64(1) ||
		summary.raw["committed"] != float64(0) {
		t.Fatalf("cleanup summary = %+v, want stopped=1 committed=0", summary)
	}
	if stops := stopSnapshot(f); len(stops) != 1 || stops[0] != "stale-1" {
		t.Fatalf("stops = %v, want only the obsolete generation", stops)
	}
}

// Retiring superseded uncommitted generations emits its own cleanup event before
// the replacement starts, and the durable promotion of that replacement remains
// a separate Info event.
func TestServiceCandidateCleanupLogsSupersededRetirement(t *testing.T) {
	f := newFakeDocker()
	md := newMarkerStoreDocker(f)
	seedOldService(f, "old-a", "fn", "service.js", "img-old", 80, 0)
	seedOldService(f, "old-b", "fn", "service.js", "img-old-b", 80, 0)
	c, logs := lifecycleLogHarness(md)

	if result := c.ApplyResult(context.Background(), "fn", noProbeTemplate(), "img-new", nil, nil); result.Err != nil {
		t.Fatalf("apply: %v", result.Err)
	}
	records := deploymentLogRecords(t, logs)
	retired := recordsByMessage(records, "Service: retired superseded candidates")
	if len(retired) != 1 || retired[0].Level != "DEBUG" ||
		retired[0].raw["count"] != float64(1) {
		t.Fatalf("retirement records = %+v, want one DEBUG retirement of one "+
			"superseded candidate", retired)
	}
	for key, want := range map[string]any{
		"app": "fn", "service": "service.js", "replica": float64(0),
		"outcome": "retired",
	} {
		if got := retired[0].raw[key]; got != want {
			t.Errorf("retirement %s = %v, want %v", key, got, want)
		}
	}
	committed := recordsByMessage(records, "Service: candidate committed")
	if len(committed) != 1 || committed[0].Level != "INFO" {
		t.Fatalf("promotion records = %+v, want the replacement promoted once",
			committed)
	}
	summary := deploymentRecord(records, "Service: reconciled")
	if summary == nil || summary.raw["committed"] != float64(1) ||
		summary.raw["started"] != float64(1) || summary.raw["stopped"] != float64(2) {
		t.Fatalf("summary = %+v, want started=1 committed=1 stopped=2", summary)
	}
}
