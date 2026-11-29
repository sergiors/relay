//go:build !integration && !e2e

// This file holds the default-suite unit coverage for the `app ls` UPDATED
// column and the `app inspect` generation/fingerprint rows rendered by
// app_render.go. Every test drives the renderers with plain state structs, so
// none of them needs PostgreSQL: coverage that requires a persisted lifecycle
// transition lives in the package-local integration suite. It also holds the
// renderer tests reclassified from the former app E2E file: they seed their
// fixtures through detailFromTemplate (the persisted snapshot shape) instead of
// a database round trip, keeping every rendered-output assertion verbatim.

package cli

import (
	"bytes"
	"sort"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/state"
)

// renderAppListOutput renders rows through the `app ls` table and returns the
// complete listing.
func renderAppListOutput(t *testing.T, rows ...state.Row) string {
	t.Helper()
	var w bytes.Buffer
	if err := renderAppList(&w, rows); err != nil {
		t.Fatalf("render app list: %v", err)
	}
	return w.String()
}

// appListRow returns the rendered table line whose first field is name.
func appListRow(t *testing.T, out, name string) string {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if fields := strings.Fields(line); len(fields) > 0 && fields[0] == name {
			return line
		}
	}
	t.Fatalf("listing has no row for %q:\n%s", name, out)
	return ""
}

// renderInspectOutput renders a detail through the inspect renderer (no
// provenance, no persisted stats) and returns whitespace-normalized output.
func renderInspectOutput(t *testing.T, detail state.Detail) string {
	t.Helper()
	var w bytes.Buffer
	if err := renderAppDetail(&w, detail, state.AppStats{}); err != nil {
		t.Fatalf("render app detail: %v", err)
	}
	return normWS(w.String())
}

// assertNoActiveNaming fails when a rendered view resurrects the retired
// "Active ..." labels for the serving generation.
func assertNoActiveNaming(t *testing.T, view, out string) {
	t.Helper()
	if strings.Contains(out, "Active") || strings.Contains(out, "ACTIVE") {
		t.Errorf("%s output must not use Active naming:\n%s", view, out)
	}
}

// The UPDATED column reports the latest persisted state change (updated_at),
// not the older prepared_at of the serving generation: an app rediscovered or
// failed long after its last successful prepare must show the recent change.
// The ages sit far from their relative-bucket edges (2h within [1h,24h), 48h
// within [24h,72h)) so test-run latency cannot flip them.
func TestAppListUpdatedUsesLatestPersistedTimestamp(t *testing.T) {
	// given
	now := time.Now()
	row := state.Row{
		Name:       "user-events-python",
		Runtime:    "python3.14",
		Status:     state.StatusDegraded,
		PreparedAt: now.Add(-48 * time.Hour).UTC().Format(time.RFC3339),
		UpdatedAt:  now.Add(-2 * time.Hour).UTC().Format(time.RFC3339),
	}

	// when
	out := renderAppListOutput(t, row)

	// then
	got := appListRow(t, out, row.Name)
	if !strings.Contains(got, "2h ago") {
		t.Errorf("UPDATED row = %q, want the updated_at age %q", got, "2h ago")
	}
	if strings.Contains(got, "2d ago") {
		t.Errorf("UPDATED row = %q, must not fall back to the prepared_at age", got)
	}
}

// A row without relational updated_at metadata still renders a meaningful age
// from prepared_at rather than a blank cell.
func TestAppListUpdatedFallsBackToPreparedAt(t *testing.T) {
	// given
	row := state.Row{
		Name:       "legacy-app",
		Runtime:    "nodejs24.x",
		Status:     state.StatusReady,
		PreparedAt: time.Now().Add(-3 * time.Hour).UTC().Format(time.RFC3339),
	}

	// when
	out := renderAppListOutput(t, row)

	// then
	got := appListRow(t, out, row.Name)
	if !strings.Contains(got, "3h ago") {
		t.Fatalf("UPDATED row = %q, want the prepared_at age %q", got, "3h ago")
	}
}

// A row with neither persisted timestamp renders the "-" placeholder: the
// column stays populated and aligned instead of collapsing to an empty cell.
func TestAppListUpdatedRendersPlaceholderWithoutTimestamps(t *testing.T) {
	// given
	row := state.Row{
		Name:    "timestampless-app",
		Runtime: "python3.14",
		Status:  state.StatusPreparing,
	}

	// when
	out := renderAppListOutput(t, row)

	// then
	fields := strings.Fields(appListRow(t, out, row.Name))
	if len(fields) != 4 {
		t.Fatalf("row fields = %v, want NAME RUNTIME STATUS UPDATED", fields)
	}
	if got := fields[3]; got != "-" {
		t.Fatalf("UPDATED cell = %q, want the %q placeholder", got, "-")
	}
}

// A rediscovered app whose desired generation differs from the published one
// shows BOTH fingerprints: the published generation stays visible and the
// pending desired value is called out after it.
func TestAppInspectShowsDesiredFingerprintWhenItDiffers(t *testing.T) {
	// given
	detail := state.Detail{
		Row: state.Row{
			Name:    "user-events-python",
			Runtime: "python3.14",
			Status:  state.StatusPreparing,
		},
		Image:              "relay-app-user-events-python",
		Fingerprint:        "published-fp",
		DesiredFingerprint: "desired-fp",
	}

	// when
	out := renderInspectOutput(t, detail)

	// then
	for _, want := range []string{
		"Status: preparing",
		"Fingerprint: sha256:published-fp",
		"Desired fingerprint: sha256:desired-fp",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
	pi, di := strings.Index(out, "Fingerprint:"),
		strings.Index(out, "Desired fingerprint:")
	if pi == -1 || di == -1 || pi > di {
		t.Fatalf("published fingerprint row must precede the desired row:\n%s", out)
	}
	assertNoActiveNaming(t, "inspect", out)
}

// When the desired fingerprint identifies the same generation as the published
// one — including a prefix-variant spelling — inspect shows only the single
// published Fingerprint row; a legacy row with no persisted desired value is
// likewise rendered without an empty desired row.
func TestAppInspectOmitsDesiredFingerprintWhenItMatchesPublished(t *testing.T) {
	for _, tc := range []struct {
		name      string
		published string
		desired   string
	}{
		{"identical stored values", "abc123hash", "abc123hash"},
		{"same value with mixed prefix spelling",
			"sha256:abc123hash", "abc123hash"},
		{"published generation without a persisted desired value",
			"abc123hash", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// given
			detail := state.Detail{
				Row: state.Row{
					Name:    "user-events-python",
					Runtime: "python3.14",
					Status:  state.StatusReady,
				},
				Image:              "relay-app-user-events-python",
				Fingerprint:        tc.published,
				DesiredFingerprint: tc.desired,
			}

			// when
			out := renderInspectOutput(t, detail)

			// then
			want := "Fingerprint: sha256:abc123hash"
			if !strings.Contains(out, want) {
				t.Errorf("inspect output missing %q\n%s", want, out)
			}
			if strings.Contains(out, "Desired fingerprint:") {
				t.Errorf("matching or absent desired fingerprint must be omitted:\n%s",
					out)
			}
			assertNoActiveNaming(t, "inspect", out)
		})
	}
}

// Initial discovery persists only a desired fingerprint: inspect renders it so
// the operator can see the pending generation, without inventing an empty
// published Fingerprint row.
func TestAppInspectShowsInitialDesiredFingerprint(t *testing.T) {
	// given
	detail := state.Detail{
		Row: state.Row{
			Name:    "welcome-email-node",
			Runtime: "nodejs24.x",
			Status:  state.StatusPreparing,
		},
		DesiredFingerprint: "first-desired-fp",
	}

	// when
	out := renderInspectOutput(t, detail)

	// then
	want := "Desired fingerprint: sha256:first-desired-fp"
	if !strings.Contains(out, want) {
		t.Errorf("inspect output missing %q\n%s", want, out)
	}
	// The published row is labelled "Fingerprint:" (capital F); the desired
	// row alone must not make a published generation look present.
	if strings.Contains(out, "Fingerprint:") {
		t.Errorf("inspect must not render a published Fingerprint row:\n%s", out)
	}
	assertNoActiveNaming(t, "inspect", out)
}

// After a new desired generation fails, the detail still describes the last
// serving generation (image, fingerprint, prepared instant) while the failure
// surfaces through Last reconcile and Last error, the failed desired
// fingerprint stays visible as a differing row, and the resource row renders
// unchanged.
func TestAppInspectFailedNewDeploymentKeepsPublishedGeneration(t *testing.T) {
	// given
	preparedAt := time.Now().Add(-4 * time.Hour).UTC().Format(time.RFC3339)
	detail := state.Detail{
		Row: state.Row{
			Name:                "user-events-python",
			Runtime:             "python3.14",
			Status:              state.StatusDegraded,
			PreparedAt:          preparedAt,
			LastReconcileStatus: state.ReconcileFailed,
		},
		Image:              "relay-app-user-events-python",
		Fingerprint:        "published-fp",
		DesiredFingerprint: "failed-desired-fp",
		LastReconcileAt: time.Now().Add(-5 * time.Minute).
			UTC().Format(time.RFC3339),
		LastError: "build failed: base image pull refused",
		Resources: &state.Resources{
			MemoryBytes: 256 << 20,
			CPUs:        0.5,
			Pids:        64,
		},
	}

	// when
	out := renderInspectOutput(t, detail)

	// then
	for _, want := range []string{
		"Status: degraded",
		"Image: relay-app-user-events-python",
		"Fingerprint: sha256:published-fp",
		"Desired fingerprint: sha256:failed-desired-fp",
		"Prepared: " + preparedAt,
		"Last reconcile: failed (5m ago)",
		"Last error: build failed: base image pull refused",
		"Resources: memory=256MiB cpus=0.5 pids=64",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
	assertNoActiveNaming(t, "inspect", out)
}

// A detail with every optional field absent still renders the compatible
// overview and zero Stats block: no blank fingerprint/timestamp rows, no
// optional section headers, and no retired "Active" naming.
func TestAppInspectIncompleteDetailRendersCompatibleOutput(t *testing.T) {
	// given
	detail := state.Detail{
		Row: state.Row{Name: "bare-app", Runtime: "", Status: state.StatusPreparing},
	}

	// when
	out := renderInspectOutput(t, detail)

	// then
	for _, want := range []string{
		"Name: bare-app",
		"Runtime: -",
		"Status: preparing",
		"Stats:",
		"Events matched: 0",
		"Last execution: never",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
	for _, absent := range []string{
		"Base image:", "Image:", "Fingerprint:", "Desired fingerprint:",
		"Prepared:", "Last reconcile:", "Last error:", "Resources:",
		"Events:", "Schedules:", "Services:", "Environment:", "Secrets:",
	} {
		if strings.Contains(out, absent) {
			t.Errorf("inspect output must omit %q for absent fields:\n%s",
				absent, out)
		}
	}
	assertNoActiveNaming(t, "inspect", out)
}

// The Environment section renders the fixed redaction marker for every name:
// even a snapshot that (incorrectly) carries a literal value never prints it.
func TestAppInspectRedactsEnvValuesFromSnapshot(t *testing.T) {
	// given
	detail := state.Detail{
		Row: state.Row{
			Name:    "env-app",
			Runtime: "python3.14",
			Status:  state.StatusReady,
		},
		Env: map[string]string{
			"API_URL": "https://api.example.com/secret-path",
			"MODE":    state.RedactedEnvValue,
		},
	}

	// when
	out := renderInspectOutput(t, detail)

	// then
	for _, want := range []string{
		"Environment:",
		"API_URL=" + state.RedactedEnvValue,
		"MODE=" + state.RedactedEnvValue,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
	if strings.Contains(out, "https://api.example.com") {
		t.Errorf("inspect leaked a literal env value:\n%s", out)
	}
}

// --- reclassified renderer fixtures (formerly the app E2E seeds) ---

// mustParseTemplate parses an app template for the renderer fixtures.
func mustParseTemplate(t *testing.T, yaml string) *app.Template {
	t.Helper()
	tmpl, err := app.ParseTemplate([]byte(yaml))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	return tmpl
}

// detailFromTemplate mirrors the persisted snapshot the state read path builds
// for a template (the state package's snapshotHandlers/Schedules/Services/
// Config/Resources semantics: name-ordered sections, redacted env names,
// secret reference names, effective resources). The write→snapshot mapping
// itself is pinned by the package-local state integration suite; these renderer
// tests consume exactly the shape a GetApp/ReadAppSummaries read returns.
func detailFromTemplate(name string, tmpl *app.Template) state.Detail {
	d := state.Detail{
		Row: state.Row{Name: name, Runtime: tmpl.Runtime},
	}
	d.Status = state.StatusPreparing
	for _, rule := range tmpl.Events {
		d.Handlers = append(d.Handlers, state.Handler{
			Name: rule.Handler, Timeout: rule.Timeout, Retries: rule.Retries,
		})
	}
	sort.Slice(d.Handlers, func(i, j int) bool { return d.Handlers[i].Name < d.Handlers[j].Name })
	for _, s := range tmpl.Schedules {
		d.Schedules = append(d.Schedules, state.Schedule{
			Name:     s.Name,
			Handler:  s.Handler,
			Cron:     s.Cron,
			Timezone: s.Location.String(),
			Timeout:  s.Timeout,
			Retries:  s.Retries,
		})
	}
	sort.Slice(d.Schedules, func(i, j int) bool { return d.Schedules[i].Name < d.Schedules[j].Name })
	for _, s := range tmpl.Services {
		d.Services = append(d.Services, state.Service{
			Name:       s.Name,
			Entrypoint: s.Entrypoint,
			Image:      s.Image,
			Host:       s.Host,
			Path:       s.Path,
			Port:       s.Port,
			Replicas:   s.Replicas,
		})
	}
	sort.Slice(d.Services, func(i, j int) bool { return d.Services[i].Name < d.Services[j].Name })
	if len(tmpl.Env) > 0 {
		d.Env = make(map[string]string, len(tmpl.Env))
		for envName := range tmpl.Env {
			d.Env[envName] = state.RedactedEnvValue
		}
	}
	if len(tmpl.Secrets) > 0 {
		d.Secrets = make(map[string]string, len(tmpl.Secrets))
		for envName, ref := range tmpl.Secrets {
			d.Secrets[envName] = ref.String()
		}
	}
	if len(tmpl.Events) > 0 || len(tmpl.Schedules) > 0 || len(tmpl.Services) > 0 {
		limits := tmpl.ResourceLimits()
		d.Resources = &state.Resources{
			MemoryBytes: limits.MemoryBytes,
			CPUs:        limits.CPUs(),
			Pids:        limits.PidsLimit,
		}
	}
	return d
}

// markDiscovered mirrors RecordDiscovered's persisted fields: a fresh row in
// the preparing status, stamped at write time.
func markDiscovered(d *state.Detail) {
	d.Status = state.StatusPreparing
	d.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
}

// markReady mirrors RecordReconcileSuccess's persisted fields: the serving
// generation plus the successful reconcile metadata.
func markReady(d *state.Detail, image, fingerprint string, preparedAt time.Time) {
	now := time.Now().UTC()
	d.Status = state.StatusReady
	d.Image = image
	d.Fingerprint = fingerprint
	d.PreparedAt = preparedAt.UTC().Format(time.RFC3339)
	d.LastReconcileStatus = state.ReconcileSuccess
	d.LastReconcileAt = now.Format(time.RFC3339)
	d.UpdatedAt = now.Format(time.RFC3339)
}

const seedPythonTmplYAML = `runtime: python3.14
resources:
  memory: 256MiB
  cpus: 0.5
  pids: 64
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
    timeout: 6s
  - handler: events.updated.handler
    pattern:
      event_name: [MODIFY]
    timeout: 20s
`

const seedNodeTmplYAML = `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`

// readyPythonDetail is the serving app the former seedTestState fixture
// persisted (success with its image/fingerprint).
func readyPythonDetail(t *testing.T) state.Detail {
	t.Helper()
	d := detailFromTemplate("user-events-python", mustParseTemplate(t, seedPythonTmplYAML))
	markReady(&d, "relay-app-user-events-python", "abc123hash", time.Now())
	return d
}

// pendingNodeDetail is the discovered-but-never-prepared app the former
// seedTestState fixture persisted.
func pendingNodeDetail(t *testing.T) state.Detail {
	t.Helper()
	d := detailFromTemplate("welcome-email-node", mustParseTemplate(t, seedNodeTmplYAML))
	markDiscovered(&d)
	return d
}

// renderDetailOutput renders detail with its persisted stats (raw, unnormalized
// output: assertions pin tabwriter padding where it is part of the contract).
func renderDetailOutput(t *testing.T, detail state.Detail, stats state.AppStats) string {
	t.Helper()
	var w bytes.Buffer
	if err := renderAppDetail(&w, detail, stats); err != nil {
		t.Fatalf("render app detail: %v", err)
	}
	return w.String()
}

// rowsFor builds the `app ls` row set from details (each embeds its Row).
func rowsFor(details ...state.Detail) []state.Row {
	rows := make([]state.Row, 0, len(details))
	for _, d := range details {
		rows = append(rows, d.Row)
	}
	return rows
}

// ls prints the concise header plus both rows with correct status, sorted. The
// inventory carries exactly NAME, RUNTIME, STATUS, UPDATED — the old HANDLERS
// column (and any workload-count replacement) is deliberately gone.
func TestAppListColumns(t *testing.T) {
	ready := readyPythonDetail(t)
	pending := pendingNodeDetail(t)
	out := renderAppListOutput(t, rowsFor(ready, pending)...)
	lines := strings.Split(strings.TrimSpace(out), "\n")
	hdr := lines[0]
	for _, col := range []string{"NAME", "RUNTIME", "STATUS", "UPDATED"} {
		if !strings.Contains(hdr, col) {
			t.Fatalf("header missing %q: %q", col, hdr)
		}
	}
	if strings.Contains(hdr, "HANDLERS") {
		t.Fatalf("header must not carry HANDLERS: %q", hdr)
	}
	var userRow, nodeRow string
	for _, l := range lines[1:] {
		if strings.HasPrefix(l, "user-events-python") {
			userRow = l
		}
		if strings.HasPrefix(l, "welcome-email-node") {
			nodeRow = l
		}
	}
	if !strings.Contains(userRow, "python3.14") || !strings.Contains(userRow, state.StatusReady) {
		t.Fatalf("user row wrong: %q", userRow)
	}
	if !strings.Contains(nodeRow, "nodejs24.x") || !strings.Contains(nodeRow, state.StatusPreparing) {
		t.Fatalf("node row wrong: %q", nodeRow)
	}
}

// TestAppListStatusesConsistentWithInspect pins that `ls` and `inspect`
// render the SAME persisted status for every public lifecycle value, so the two
// views can never disagree about an app's state. It exercises the full
// public set — preparing, building, reconciling, ready, degraded, unavailable —
// through the two renderers.
func TestAppListStatusesConsistentWithInspect(t *testing.T) {
	tmpl := mustParseTemplate(t, "runtime: nodejs24.x\nevents:\n  - handler: index.hi\n    pattern:\n      event_name: [INSERT]\n")
	detailFor := func(name string) state.Detail {
		return detailFromTemplate(name, tmpl)
	}

	// Each status in the persisted shape its production write path produces.
	preparing := detailFor("st-preparing")
	markDiscovered(&preparing)

	building := detailFor("st-building")
	markDiscovered(&building)
	building.Status = state.StatusBuilding

	reconciling := detailFor("st-reconciling")
	markDiscovered(&reconciling)
	reconciling.Status = state.StatusReconciling

	ready := detailFor("st-ready")
	markReady(&ready, "img", "fp", time.Now())

	degraded := detailFor("st-degraded")
	markReady(&degraded, "img", "fp", time.Now())
	degraded.Status = state.StatusDegraded
	degraded.LastReconcileStatus = state.ReconcileFailed
	degraded.LastError = "service failed"

	unavailable := detailFor("st-unavailable")
	markDiscovered(&unavailable)
	unavailable.Status = state.StatusUnavailable
	unavailable.LastReconcileStatus = state.ReconcileFailed
	unavailable.LastError = "build failed"

	details := []state.Detail{preparing, building, reconciling, ready, degraded, unavailable}
	want := map[string]string{
		"st-preparing":   state.StatusPreparing,
		"st-building":    state.StatusBuilding,
		"st-reconciling": state.StatusReconciling,
		"st-ready":       state.StatusReady,
		"st-degraded":    state.StatusDegraded,
		"st-unavailable": state.StatusUnavailable,
	}

	// ls: each row carries its status column verbatim.
	out := renderAppListOutput(t, rowsFor(details...)...)
	rows := map[string]string{}
	for _, l := range strings.Split(strings.TrimSpace(out), "\n")[1:] {
		fields := strings.Fields(l)
		if len(fields) >= 3 {
			rows[fields[0]] = fields[2]
		}
	}
	for name, status := range want {
		if got := rows[name]; got != status {
			t.Errorf("ls status for %s = %q, want %q", name, got, status)
		}
		// inspect: the same persisted snapshot renders the same status.
		var detail state.Detail
		for _, d := range details {
			if d.Name == name {
				detail = d
			}
		}
		if detail.Name == "" {
			t.Fatalf("expected function %s", name)
		}
		out := normWS(renderInspectOutput(t, detail))
		if !strings.Contains(out, "Status: "+status) {
			t.Errorf("inspect status for %s missing %q:\n%s", name, status, out)
		}
	}
}

// inspect returns full detail including handlers and timeouts.
func TestAppInspectDetail(t *testing.T) {
	detail := readyPythonDetail(t)
	out := normWS(renderInspectOutput(t, detail))
	// Whitespace is normalized: this test pins which detail rows render, not
	// their tabwriter column alignment (that is anchored in TestPrintStats).
	for _, want := range []string{
		"Name: user-events-python",
		"Runtime: python3.14",
		"Status: ready",
		"Image: relay-app-user-events-python",
		"Fingerprint: sha256:abc123hash",
		"Prepared:",
		"Last reconcile:",
		"Resources: memory=256MiB cpus=0.5 pids=64",
		"events.created.handler",
		"timeout=6s",
		"events.updated.handler",
		"timeout=20s",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
}

// A pending app omits Image/Fingerprint/Prepared.
func TestAppInspectPendingOmitsActiveFields(t *testing.T) {
	out := renderInspectOutput(t, pendingNodeDetail(t))
	if strings.Contains(out, "Image:") || strings.Contains(out, "Prepared:") || strings.Contains(out, "Fingerprint:") {
		t.Fatalf("pending function should omit Image/Fingerprint/Prepared:\n%s", out)
	}
}

// renderAppDetail appends a per-app stats section between the metadata block
// and the Handlers section, using the same wider padding as Handlers for visual
// grouping. The long label "Handler successes:" drives the value column.
func TestAppInspectStatsSection(t *testing.T) {
	detail := readyPythonDetail(t)
	stats := state.AppStats{
		App:                 "user-events-python",
		EventsMatchedTotal:  12493,
		HandlerSuccessTotal: 12470,
		HandlerFailureTotal: 23,
		RetryTotal:          17,
		DLQTotal:            2,
	}
	out := normWS(renderDetailOutput(t, detail, stats))
	for _, want := range []string{
		"Stats:",
		"Events matched: 12493",
		"Handler successes: 12470",
		"Handler failures: 23",
		"Handler retries: 17",
		"Invocations exhausted: 2",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
	// The Stats section sits between the metadata and Events, so Events still
	// renders after it.
	si, hi := strings.Index(out, "Stats:"), strings.Index(out, "Events:")
	if si == -1 || hi == -1 || si > hi {
		t.Fatalf("Stats section should precede Events:\n%s", out)
	}
}

// An app with no recorded stats still renders a predictable zero Stats
// section rather than omitting it.
func TestAppInspectStatsZeroWithoutRow(t *testing.T) {
	out := normWS(renderInspectOutput(t, readyPythonDetail(t)))
	for _, want := range []string{
		"Stats:",
		"Events matched: 0",
		"Handler successes: 0",
		"Handler failures: 0",
		"Handler retries: 0",
		"Invocations exhausted: 0",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
}

// TestAppInspectShowsEnvSecretsMappings verifies inspect renders the env
// NAMES (values redacted) and secret REFERENCE names, but never a literal env
// value and never a secret value.
func TestAppInspectShowsEnvSecretsMappings(t *testing.T) {
	tmpl := mustParseTemplate(t, `runtime: python3.14
env:
  API_URL: https://api.example.com
secrets:
  DATABASE_URL: database-url
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
`)
	detail := detailFromTemplate("user-events-python", tmpl)
	markReady(&detail, "img", "fp", time.Now())

	out := renderInspectOutput(t, detail)
	for _, want := range []string{
		"Environment:",
		"API_URL=[redacted]",
		"Secrets:",
		"DATABASE_URL=database-url",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
	// Inspect shows env NAMES only: the literal env value and any secret value
	// must never appear.
	for _, leaked := range []string{"https://api.example.com", "postgres://", "database-url-secret"} {
		if strings.Contains(out, leaked) {
			t.Errorf("inspect leaked a value %q:\n%s", leaked, out)
		}
	}
}

// An app with schedules renders a Schedules section after Events, showing
// the verbatim cron expression, effective timezone, and resolved timeout.
func TestAppInspectSchedulesSection(t *testing.T) {
	tmpl := mustParseTemplate(t, `runtime: python3.14
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
schedules:
  - name: jobs.cleanup.handler
    handler: jobs.cleanup.handler
    cron: "0 3 * * *"
  - name: jobs.report.handler
    handler: jobs.report.handler
    cron: "0 8 * * 1-5"
    timezone: Europe/Rome
    timeout: 20s
`)
	detail := detailFromTemplate("user-events-python", tmpl)
	markReady(&detail, "img", "fp", time.Now())

	out := renderDetailOutput(t, detail, state.AppStats{})

	// The Schedules section follows Events.
	ei, si := strings.Index(out, "Events:"), strings.Index(out, "Schedules:")
	if ei == -1 || si == -1 || ei > si {
		t.Fatalf("Schedules should follow Events:\n%s", out)
	}
	for _, want := range []string{
		`jobs.cleanup.handler   handler=jobs.cleanup.handler cron="0 3 * * *" (At 03:00) timezone=UTC timeout=6s`,
		`jobs.report.handler    handler=jobs.report.handler cron="0 8 * * 1-5" (At 08:00, Monday through Friday) timezone=Europe/Rome timeout=20s`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
}

// inspectSchedules is a helper that builds the persisted detail for an app
// whose template schedules match scheds (yaml fragments), then returns the
// rendered inspect Schedules output (raw, so tabwriter padding stays part of
// the contract).
func inspectSchedules(t *testing.T, scheds string) string {
	t.Helper()
	tmpl, err := app.ParseTemplate([]byte(`runtime: python3.14
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
schedules:
` + scheds))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	detail := detailFromTemplate("user-events-python", tmpl)
	markReady(&detail, "img", "fp", time.Now())
	return renderDetailOutput(t, detail, state.AppStats{})
}

// Descriptions always use 24-hour time: the 08:30 schedule must not contain
// AM/PM.
func TestAppInspectSchedulesNoAMPM(t *testing.T) {
	out := inspectSchedules(t, `  - name: report
    handler: jobs.report.handler
    cron: "30 8 * * 1-5"
`)
	if !strings.Contains(out, `cron="30 8 * * 1-5" (At 08:30, Monday through Friday) timezone=UTC`) {
		t.Errorf("inspect output missing 24h description:\n%s", out)
	}
	if strings.Contains(out, "AM") || strings.Contains(out, "PM") {
		t.Errorf("inspect output must not contain AM/PM:\n%s", out)
	}
}

// The description is independent of the schedule's timezone: two rows that
// differ only in timezone render the identical description text.
func TestAppInspectSchedulesTimezoneIndependence(t *testing.T) {
	out := inspectSchedules(t, `  - name: a
    handler: jobs.a.handler
    cron: "0 0 * * *"
    timezone: America/Sao_Paulo
  - name: b
    handler: jobs.b.handler
    cron: "0 0 * * *"
    timezone: Europe/Rome
`)
	// Extract both description substrings and assert equality. The description
	// is purely an app of the cron; the timezone column must not alter it.
	if !strings.Contains(out, `cron="0 0 * * *" (At 00:00) timezone=America/Sao_Paulo`) {
		t.Errorf("inspect output missing first row description:\n%s", out)
	}
	if !strings.Contains(out, `cron="0 0 * * *" (At 00:00) timezone=Europe/Rome`) {
		t.Errorf("inspect output missing second row description:\n%s", out)
	}
}

// When description generation fails, inspect falls back to the raw cron output
// (no parentheses) and never fails. The error path is exercised by injecting a
// descriptor that always fails via the describeCronFunc seam.
func TestAppInspectSchedulesDescriptionFallback(t *testing.T) {
	orig := describeCronFunc
	describeCronFunc = func(string) (string, bool) { return "", false }
	defer func() { describeCronFunc = orig }()

	out := inspectSchedules(t, `  - name: cleanup
    handler: jobs.cleanup.handler
    cron: "0 3 * * *"
`)
	if !strings.Contains(out, `cleanup   handler=jobs.cleanup.handler cron="0 3 * * *" timezone=UTC timeout=6s`) {
		t.Errorf("inspect fallback output missing raw cron row:\n%s", out)
	}
	// The schedule row must not carry a parenthesized description. (Note: the
	// whole output may contain parens elsewhere, e.g. "Last reconcile (0s ago)",
	// so scope the check to the schedule row only.)
	if strings.Contains(out, `cron="0 3 * * *" (`) {
		t.Errorf("inspect fallback output must not contain a parenthesized description:\n%s", out)
	}
}

// A template without schedules renders no Schedules: header.
func TestAppInspectNoSchedulesHeader(t *testing.T) {
	out := renderInspectOutput(t, readyPythonDetail(t))
	if strings.Contains(out, "Schedules:") {
		t.Fatalf("inspect must omit Schedules: for a template without schedules:\n%s", out)
	}
}

// An app with services renders a Services section after Schedules (or
// after Events when no schedules) and before Environment, showing the effective
// entrypoint file, port, and replica count (defaults applied).
func TestAppInspectServicesSection(t *testing.T) {
	out := inspectServicesWithEnv(t, `  - name: service
    entrypoint: service.js
`, true)
	for _, want := range []string{"Services:", "service", "source=service.js", "port=80", "replicas=1"} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
	ei, si, env := strings.Index(out, "Events:"), strings.Index(out, "Services:"), strings.Index(out, "Environment:")
	if ei == -1 || si == -1 || ei > si {
		t.Fatalf("Services should follow Events:\n%s", out)
	}
	if env == -1 || env < si {
		t.Fatalf("Environment should follow Services:\n%s", out)
	}
}

// Explicit port/replicas override the defaults.
func TestAppInspectServicesExplicit(t *testing.T) {
	out := inspectServices(t, `  - name: api
    entrypoint: api.js
    port: 3000
    replicas: 3
`)
	for _, want := range []string{"Services:", "api", "source=api.js", "port=3000", "replicas=3"} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
}

// A configured path renders alongside port/replicas; a host-only service keeps
// the pre-path rendering with no path token.
func TestAppInspectServicesPath(t *testing.T) {
	out := inspectServices(t, `  - name: v2
    entrypoint: v2.js
    host: api.example.com
    path: /v2
    port: 3000
  - name: plain
    entrypoint: plain.js
    port: 80
`)
	if !strings.Contains(out, "path=/v2") {
		t.Errorf("inspect output missing path=/v2\n%s", out)
	}
	if !strings.Contains(out, "plain.js") {
		t.Errorf("inspect output missing plain.js\n%s", out)
	}
	if strings.Contains(out, "plain.js\tport=80 replicas=1 path=") {
		t.Errorf("host-only service must not render a path token\n%s", out)
	}
}

// Services render after Schedules when both are present.
func TestAppInspectServicesAfterSchedules(t *testing.T) {
	tmpl := mustParseTemplate(t, `runtime: python3.14
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
schedules:
  - name: jobs.cleanup.handler
    handler: jobs.cleanup.handler
    cron: "0 3 * * *"
services:
  - name: service
    entrypoint: service.js
`)
	detail := detailFromTemplate("user-events-python", tmpl)
	markReady(&detail, "img", "fp", time.Now())

	out := renderInspectOutput(t, detail)
	si, se := strings.Index(out, "Schedules:"), strings.Index(out, "Services:")
	if si == -1 || se == -1 || si > se {
		t.Fatalf("Services should follow Schedules:\n%s", out)
	}
}

// A template without services renders no Services: header.
func TestAppInspectNoServicesHeader(t *testing.T) {
	out := renderInspectOutput(t, readyPythonDetail(t))
	if strings.Contains(out, "Services:") {
		t.Fatalf("inspect must omit Services: for a template without services:\n%s", out)
	}
}

// inspectServices is a helper that builds the persisted detail for an app
// whose template services match svcs (yaml fragments), then returns the
// rendered inspect output (raw). When withEnv is true the template also
// defines an env var so the Environment section renders (to assert ordering).
func inspectServices(t *testing.T, svcs string) string {
	t.Helper()
	return inspectServicesWithEnv(t, svcs, false)
}

func inspectServicesWithEnv(t *testing.T, svcs string, withEnv bool) string {
	t.Helper()
	tmplBody := `runtime: python3.14
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
`
	if withEnv {
		tmplBody += "env:\n  FOO: bar\n"
	}
	tmpl, err := app.ParseTemplate([]byte(tmplBody + "services:\n" + svcs))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	detail := detailFromTemplate("user-events-python", tmpl)
	markReady(&detail, "img", "fp", time.Now())
	return renderDetailOutput(t, detail, state.AppStats{})
}

// The Stats section renders the four per-app execution-history timestamps
// as relative ages ("2m ago"-style rows) after the Invocations exhausted line.
//
// LastExecutionAt/LastSuccessAt are seeded two minutes old on purpose:
// relativeAgo floors elapsed seconds, so the floor edge of a
// seconds-formatted row ("2s ago" -> "3s ago") sits 1.0 seconds from the
// seeded age and a busy host (the full test suite shares this box)
// crossing it flips the rendered string. A two-minute age lands in the
// minutes bucket, roughly 59-60 seconds away from its next floor edge at 3m
// (RFC3339 truncates the fractional second, so the stored age runs slightly
// past two minutes) — far wider than realistic render-time jitter, though
// not an unconditional guarantee.
func TestAppInspectStatsTimestamps(t *testing.T) {
	detail := readyPythonDetail(t)
	exec := time.Now().Add(-2 * time.Minute).UTC()
	failure := time.Now().Add(-90 * time.Second).UTC()
	dlq := time.Now().Add(-48 * time.Hour).UTC()
	stats := state.AppStats{
		App:                 "user-events-python",
		EventsMatchedTotal:  10,
		HandlerSuccessTotal: 8,
		HandlerFailureTotal: 2,
		RetryTotal:          4,
		DLQTotal:            1,
		LastExecutionAt:     exec.Format(time.RFC3339),
		LastSuccessAt:       exec.Format(time.RFC3339),
		LastFailureAt:       failure.Format(time.RFC3339),
		LastDLQAt:           dlq.Format(time.RFC3339),
	}
	out := normWS(renderDetailOutput(t, detail, stats))
	for _, want := range []string{
		"Last execution: 2m ago",
		"Last success: 2m ago",
		"Last failure: 1m ago",
		"Last exhaustion: 2d ago",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
	// The rows come after "Invocations exhausted:".
	after := strings.Index(out, "Invocations exhausted:")
	for _, row := range []string{"Last execution:", "Last success:", "Last failure:", "Last exhaustion:"} {
		i := strings.Index(out, row)
		if i == -1 || i < after {
			t.Errorf("%s must follow Invocations exhausted (order):\n%s", row, out)
		}
	}
}

// An app whose timestamps were never observed renders "never" instead of
// an empty relative age.
func TestAppInspectStatsTimestampsNever(t *testing.T) {
	detail := readyPythonDetail(t)
	stats := state.AppStats{App: "user-events-python", EventsMatchedTotal: 3}
	out := normWS(renderDetailOutput(t, detail, stats))
	for _, want := range []string{
		"Last execution: never",
		"Last success: never",
		"Last failure: never",
		"Last exhaustion: never",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
}

// TestAppBuildingStatusAndEmptyRuntimeRendering pins the state-reporting
// contract for an app caught mid-managed-runtime-build: `ls` and `inspect`
// render the same persisted "building" status verbatim, and a service-only
// template (which parses with no runtime) renders its empty runtime as "-"
// rather than a blank cell in both views. This is the CLI-side counterpart of
// the persistence test that resets a stale building status on restart. The
// service path never publishes building (services have no Relay-owned Dockerfile
// build), so the persisted building status is exercised on a runtime app.
func TestAppBuildingStatusAndEmptyRuntimeRendering(t *testing.T) {
	// A runtime app with a persisted building status (written at the
	// managed-runtime image build boundary).
	runtimeBuilding := detailFromTemplate("runtime-building", mustParseTemplate(t, `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`))
	markDiscovered(&runtimeBuilding)
	runtimeBuilding.Status = state.StatusBuilding

	// A template whose only workload is an image-backed service: the runtime may
	// be omitted entirely, so the persisted Runtime is empty.
	svcOnly := detailFromTemplate("svc-only", mustParseTemplate(t, `services:
  - name: api
    image: ghcr.io/acme/api:1.2
    port: 8080
`))
	markDiscovered(&svcOnly)

	// ls: the building row carries the building status; the service-only row
	// carries the "-" runtime placeholder (columns are NAME RUNTIME STATUS
	// UPDATED, so the placeholder is field 1).
	out := renderAppListOutput(t, rowsFor(runtimeBuilding, svcOnly)...)
	rows := map[string][]string{}
	for _, l := range strings.Split(strings.TrimSpace(out), "\n")[1:] {
		fields := strings.Fields(l)
		if len(fields) > 0 {
			rows[fields[0]] = fields
		}
	}
	if f := rows["runtime-building"]; len(f) < 3 || f[2] != state.StatusBuilding {
		t.Fatalf("runtime row = %v, want status %q", f, state.StatusBuilding)
	}
	if f := rows["svc-only"]; len(f) < 3 || f[1] != "-" {
		t.Fatalf("svc-only row = %v, want runtime placeholder '-'", f)
	}

	// inspect: the same persisted snapshots render the same status and the same
	// runtime placeholder.
	inspectOut := normWS(renderInspectOutput(t, runtimeBuilding))
	if !strings.Contains(inspectOut, "Status: "+state.StatusBuilding) {
		t.Errorf("inspect output missing building status:\n%s", inspectOut)
	}
	svcOut := normWS(renderInspectOutput(t, svcOnly))
	if !strings.Contains(svcOut, "Runtime: -") {
		t.Errorf("inspect output missing 'Runtime: -':\n%s", svcOut)
	}
}

// TestAppInspectFailedNewDeploymentRetainsPublishedGeneration pins the
// operator view across a persisted failed new deployment: after rediscovery
// advances the desired fingerprint and the reconcile fails, inspect keeps the
// last serving image/fingerprint/prepared rows, shows the differing desired
// fingerprint, and surfaces Last reconcile/Last error, while `ls` reports the
// latest persisted updated_at (the failure write), not the four-hour-old
// prepared_at of the serving generation. The renderer-level shape of this view
// is also covered by the default-suite tests above; this test owns the failure
// snapshot feeding it.
func TestAppInspectFailedNewDeploymentRetainsPublishedGeneration(t *testing.T) {
	tmpl := mustParseTemplate(t, `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
`)
	name := "st-failed-desired"

	// given: a serving generation prepared four hours ago.
	preparedAt := time.Now().Add(-4 * time.Hour).UTC()
	detail := detailFromTemplate(name, tmpl)
	markReady(&detail, "relay-app-"+name, "published-fp", preparedAt)

	// when: a new desired generation is discovered and its reconcile fails.
	detail.DesiredFingerprint = "desired-fp"
	detail.Status = state.StatusDegraded
	detail.LastReconcileStatus = state.ReconcileFailed
	detail.LastReconcileAt = time.Now().UTC().Format(time.RFC3339)
	detail.LastError = "build failed"
	detail.UpdatedAt = time.Now().UTC().Format(time.RFC3339)

	// then: inspect retains the published generation and shows the failure.
	out := normWS(renderInspectOutput(t, detail))
	for _, want := range []string{
		"Status: " + state.StatusDegraded,
		"Image: relay-app-" + name,
		"Fingerprint: sha256:published-fp",
		"Desired fingerprint: sha256:desired-fp",
		"Prepared: " + preparedAt.Format(time.RFC3339),
		"Last reconcile: " + state.ReconcileFailed,
		"Last error: build failed",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
	if strings.Contains(out, "Active") {
		t.Errorf("inspect must not use Active naming:\n%s", out)
	}

	// ls: the UPDATED column reports the latest persisted change, not the
	// serving generation's four-hour-old prepared_at.
	listOut := renderAppListOutput(t, rowsFor(detail)...)
	row := ""
	for _, l := range strings.Split(strings.TrimSpace(listOut), "\n")[1:] {
		if fields := strings.Fields(l); len(fields) > 0 && fields[0] == name {
			row = l
		}
	}
	if row == "" {
		t.Fatalf("ls missing row for %s:\n%s", name, listOut)
	}
	if !strings.Contains(row, state.StatusDegraded) {
		t.Errorf("ls row = %q, want status %q", row, state.StatusDegraded)
	}
	if strings.Contains(row, "4h ago") {
		t.Errorf("ls UPDATED = %q, must not report the old prepared_at", row)
	}
	if !strings.Contains(row, "ago") {
		t.Errorf("ls UPDATED = %q, want a rendered relative age", row)
	}
}

// Services using entrypoint and image sources render with their source kind
// prefix, so an operator can tell how each service is produced.
func TestAppInspectServicesSourceKinds(t *testing.T) {
	tmpl := mustParseTemplate(t, `runtime: nodejs24.x
events:
  - handler: events.created.handler
    pattern:
      event_name: [INSERT]
services:
  - name: service
    entrypoint: service.js
    port: 3000
  - name: api
    image: ghcr.io/acme/api:1.2
    port: 9090
`)
	detail := detailFromTemplate("src-kinds", tmpl)
	markReady(&detail, "img", "fp", time.Now())

	out := renderDetailOutput(t, detail, state.AppStats{})
	for _, want := range []string{
		"service.js", "port=3000",
		"image:ghcr.io/acme/api:1.2", "port=9090",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("inspect output missing %q\n%s", want, out)
		}
	}
}
