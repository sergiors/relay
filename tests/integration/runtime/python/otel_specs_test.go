//go:build integration

package python_test

// Direct regression coverage for the plan fixtures' extraction and write-once
// contracts: the managed OTel install set is read from the engine's REAL
// invocation BuildPlan, the extractor is driven over crafted missing and
// invalid commands, and the shared Once fixtures are proven to record
// failures for every caller. Everything here is pure Go over the exported
// engine API — no Python interpreter, installer, network, or other external
// dependency — so the regression can never be masked by an environmental
// condition.

import (
	"errors"
	"strings"
	"sync"
	"testing"

	"relay/internal/runtime/plan"
	"relay/internal/runtime/python"
)

// TestOtelPythonSpecsExtractedFromInvocationPlan is the core regression: the
// engine stages the managed OTel install in BeforeSourceInstall, not the
// post-source Install phase, so the fixture must extract the four floor specs
// from the phase the invocation image actually runs.
func TestOtelPythonSpecsExtractedFromInvocationPlan(t *testing.T) {
	// Given the engine's real invocation BuildPlan (handlers present: the
	// image that serves event/schedule invocations)
	dir := t.TempDir()
	p, err := python.Engine{}.Plan(planSpec, dir, []string{"handler"})
	if err != nil {
		t.Fatalf("plan the invocation layout: %v", err)
	}

	// When the fixture extracts the managed install set from the plan
	specs, err := otelPythonSpecsFrom(p)
	if err != nil {
		t.Fatalf("extract the managed OTel install set: %v", err)
	}

	// Then the set covers exactly the four version-coupled distributions,
	// each spec still carrying its version constraint verbatim (the
	// extractor neither strips nor invents version text).
	if len(specs) != len(otelSpecPackages) {
		t.Fatalf("specs = %v, want exactly the four managed distributions", specs)
	}
	for _, managed := range otelSpecPackages {
		found := false
		for _, spec := range specs {
			if otelSpecName.FindString(spec) != managed.name {
				continue
			}
			found = true
			if !strings.ContainsAny(strings.TrimPrefix(spec, managed.name), "<>=!~") {
				t.Errorf("spec %q carries no version constraint", spec)
			}
		}
		if !found {
			t.Errorf("specs = %v, want a %s spec (%s)", specs, managed.kind, managed.name)
		}
	}

	// And the once-wrapped accessor the materialized install consumes
	// returns exactly the same set.
	fromFixture := otelPythonSpecs(t)
	if strings.Join(fromFixture, "\x00") != strings.Join(specs, "\x00") {
		t.Errorf("fixture set = %v, want the plan-extracted %v", fromFixture, specs)
	}
}

// TestOtelPythonSpecsFromSkipsCommandsWithoutTheOTelMarker proves extraction
// is content-addressed, not positional: the managed set is found whichever
// position its command occupies in the phase, and neighbouring commands (a
// requirements layer, the pinned zuvloop install) never leak into the set.
func TestOtelPythonSpecsFromSkipsCommandsWithoutTheOTelMarker(t *testing.T) {
	// Given a plan whose managed OTel install sits BEHIND other commands,
	// one of which carries its own single-quoted spec
	p := plan.BuildPlan{
		BeforeSourceInstall: []string{
			"uv pip install --system --no-cache -r requirements.txt",
			"uv pip install --system --no-cache 'zuvloop==9.9.9'",
			"uv pip install --system --no-cache 'opentelemetry-api>=0.0.0,<99'" +
				" 'opentelemetry-sdk>=0.0.0,<99'" +
				" 'opentelemetry-exporter-otlp-proto-grpc>=0.0.0,<99'" +
				" 'opentelemetry-exporter-otlp-proto-http>=0.0.0,<99'",
		},
	}

	// When the fixture extracts the set
	specs, err := otelPythonSpecsFrom(p)
	if err != nil {
		t.Fatalf("extract the managed OTel install set: %v", err)
	}

	// Then exactly the four OTel specs come back, in command order, and
	// none of the neighbouring commands' arguments leak in.
	if len(specs) != len(otelSpecPackages) {
		t.Fatalf("specs = %v, want only the four OTel specs", specs)
	}
	wantOrder := []string{
		"opentelemetry-api",
		"opentelemetry-sdk",
		"opentelemetry-exporter-otlp-proto-grpc",
		"opentelemetry-exporter-otlp-proto-http",
	}
	for i, spec := range specs {
		if pkg := otelSpecName.FindString(spec); pkg != wantOrder[i] {
			t.Errorf("specs[%d] = %q, want distribution %q (command order preserved)",
				i, spec, wantOrder[i])
		}
	}
}

// TestOtelPythonSpecsFromReportsMissingOrInvalidCommands pins the
// extractor's failure contract: each broken plan shape fails with an explicit
// error naming what is wrong — the wrong phase, an unquotable command, an
// unrecognized distribution, or an incomplete set — and never yields a
// partial set beside the error.
func TestOtelPythonSpecsFromReportsMissingOrInvalidCommands(t *testing.T) {
	const (
		apiOnlyCmd  = "uv pip install --system --no-cache 'opentelemetry-api>=0.0.0,<99'"
		unquotedCmd = "uv pip install --system --no-cache opentelemetry-api>=0.0.0,<99"
		foreignCmd  = "uv pip install --system --no-cache 'opentelemetry-fake-dist>=0.0.0,<99'"
	)
	beforeSource := func(cmds ...string) plan.BuildPlan {
		return plan.BuildPlan{BeforeSourceInstall: cmds}
	}
	tests := []struct {
		name    string
		plan    plan.BuildPlan
		wantErr string
	}{
		{
			name:    "no managed install in any phase",
			plan:    plan.BuildPlan{},
			wantErr: "carries no managed OTel install command",
		},
		{
			name:    "managed install only in the post-source phase",
			plan:    plan.BuildPlan{Install: []string{apiOnlyCmd}},
			wantErr: "carries no managed OTel install command",
		},
		{
			name:    "command carries no single-quoted spec",
			plan:    beforeSource(unquotedCmd),
			wantErr: "carries no single-quoted spec",
		},
		{
			name:    "spec is not a managed distribution",
			plan:    beforeSource(foreignCmd),
			wantErr: "is not one of the four managed distributions",
		},
		{
			name:    "set covers only the API",
			plan:    beforeSource(apiOnlyCmd),
			wantErr: "missing specs for: SDK, HTTP exporter, gRPC exporter",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// When the fixture extracts from the broken plan
			specs, err := otelPythonSpecsFrom(tc.plan)

			// Then an explicit error names the defect and no partial
			// set is returned alongside it.
			if err == nil {
				t.Fatalf("specs = %v, want the explicit error %q", specs, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want it to name %q", err, tc.wantErr)
			}
			if len(specs) != 0 {
				t.Errorf("specs = %v, want no partial set beside an error", specs)
			}
		})
	}
}

// TestSharedDirFetchRecordsLoadFailureForEveryCaller pins the nested-once
// contract of the shared install directory: a load failure is recorded before
// the Once completes, so every caller — sequential or concurrent, including
// those arriving after the failing load — observes the same error rather than
// the zero-value empty directory that would read as an ambient success.
func TestSharedDirFetchRecordsLoadFailureForEveryCaller(t *testing.T) {
	// Given a shared directory whose load fails deterministically
	s := &sharedDir{message: "loader failed"}
	loadErr := errors.New("load failed deterministically")
	loads := 0
	load := func() (string, bool, error) {
		loads++
		return "", false, loadErr
	}

	// When one sequential and several concurrent callers fetch the directory
	dir, owned, err := s.fetch(load)
	if err != loadErr {
		t.Fatalf("first caller err = %v, want the recorded %v", err, loadErr)
	}
	if dir != "" || owned {
		t.Errorf("failed load recorded dir = %q, owned = %v; want the zero directory with an error",
			dir, owned)
	}
	const callers = 8
	results := make([]error, callers)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, e := s.fetch(load)
			results[i] = e
		}()
	}
	wg.Wait()

	// Then every caller gets the same recorded error and load ran once.
	for i, err := range results {
		if err != loadErr {
			t.Errorf("caller %d err = %v, want the recorded %v", i, err, loadErr)
		}
	}
	if loads != 1 {
		t.Errorf("load ran %d times, want exactly once", loads)
	}
}

// TestSharedDirFetchSharesRecordedSuccess keeps the legitimate empty-dir
// success distinguishable from a captured failure: when load itself reports
// the ambient resource, every later caller receives that same nil-error
// result without re-running it.
func TestSharedDirFetchSharesRecordedSuccess(t *testing.T) {
	// Given a shared directory whose load proves the ambient resource
	s := &sharedDir{message: "loader failed"}
	loads := 0
	load := func() (string, bool, error) {
		loads++
		return "", false, nil // borrowed, empty: the host provides it
	}

	// When two callers fetch the directory
	dir1, owned1, err1 := s.fetch(load)
	dir2, owned2, err2 := s.fetch(load)

	// Then both observe the same recorded success and load ran once.
	if err1 != nil || err2 != nil {
		t.Fatalf("errors = (%v, %v), want nil for an ambient success", err1, err2)
	}
	if dir1 != "" || dir2 != "" || owned1 || owned2 {
		t.Errorf("results = (%q,%v), (%q,%v); want two empty borrowed successes",
			dir1, owned1, dir2, owned2)
	}
	if loads != 1 {
		t.Errorf("load ran %d times, want exactly once", loads)
	}
}

// TestOtelSpecsFixtureRecordsComputeFailureForEveryCaller pins the same
// write-once failure contract for the managed-install set: a compute failure
// is stored before the Once completes, so no caller can observe the zero
// value as an empty successful set.
func TestOtelSpecsFixtureRecordsComputeFailureForEveryCaller(t *testing.T) {
	// Given a fixture whose compute fails deterministically
	f := &otelSpecsFixture{}
	computeErr := errors.New("compute failed deterministically")
	compute := func() ([]string, error) {
		return nil, computeErr
	}

	// When two callers resolve the set
	val1, err1 := f.resolve(compute)
	val2, err2 := f.resolve(compute)

	// Then both get the same recorded error, neither gets a value,
	// and compute ran once.
	if err1 != computeErr || err2 != computeErr {
		t.Fatalf("errors = (%v, %v), want the recorded %v on both callers", err1, err2, computeErr)
	}
	if val1 != nil || val2 != nil {
		t.Errorf("values = (%v, %v), want nil beside an error", val1, val2)
	}
	computeCalls := 0
	if _, err := f.resolve(func() ([]string, error) {
		computeCalls++
		return nil, nil
	}); err != computeErr || computeCalls != 0 {
		t.Errorf("post-failure resolve (calls %d, err %v): want the recorded error, no re-run",
			computeCalls, err)
	}
}

// TestOtelSpecsFixtureSharesComputedSet keeps the success side of the
// write-once contract: the first caller's computed set is handed to every
// later caller unchanged, without recomputation.
func TestOtelSpecsFixtureSharesComputedSet(t *testing.T) {
	// Given a fixture whose compute succeeds once
	f := &otelSpecsFixture{}
	want := []string{"opentelemetry-api>=0.0.0,<99", "opentelemetry-sdk>=0.0.0,<99"}
	computeCalls := 0
	compute := func() ([]string, error) {
		computeCalls++
		return want, nil
	}

	// When two callers resolve the set
	val1, err1 := f.resolve(compute)
	val2, err2 := f.resolve(compute)

	// Then both get the same computed set with no error, and compute
	// ran exactly once.
	if err1 != nil || err2 != nil {
		t.Fatalf("errors = (%v, %v), want nil", err1, err2)
	}
	if strings.Join(val1, "\x00") != strings.Join(want, "\x00") ||
		strings.Join(val2, "\x00") != strings.Join(want, "\x00") {
		t.Errorf("values = (%v, %v), want the computed %v", val1, val2, want)
	}
	if computeCalls != 1 {
		t.Errorf("compute ran %d times, want exactly once", computeCalls)
	}
}
