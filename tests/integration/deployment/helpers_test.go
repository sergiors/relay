//go:build integration

// Shared fixtures for the black-box deployment integration suite: one state
// handle per test over an isolated schema, fresh temp Git/app directories, and
// the seeding/observation helpers the coordinator tests share. Everything here
// drives exported Coordinator and State API only; the private in-memory seams
// (applied snapshot, uncertain/retry state, kick channel, drift and sync
// passes) stay with the package-local tests in internal/deployment.
package deployment_test

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/deployment"
	"relay/internal/state"
	"relay/internal/testutil"
)

const (
	deployRepo = "git@github.com:acme/r.git"
	commitOne  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	commitTwo  = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

const coordinatorTemplate = "runtime: nodejs24.x\nevents:\n  - handler: index.hi\n    pattern:\n      event_name: [INSERT]\n"

// coordinatorEnv bundles one coordinator test's state handle and config.
type coordinatorEnv struct {
	st *state.State
	// dsn is the schema-pinned DSN behind st, retained for fixtures that need
	// raw SQL against the SAME schema (test-local failure triggers).
	dsn string
	cfg deployment.Config
	log *testutil.SyncBuffer
}

// newCoordinatorEnv builds ONE state handle shared by the test and the
// coordinator, plus a config over fresh temp directories and a capturing
// logger. The logger writes through a SyncBuffer because the background loop
// logs concurrently with the test goroutine's assertions.
func newCoordinatorEnv(t *testing.T) *coordinatorEnv {
	t.Helper()
	gitDir := t.TempDir()
	logBuf := &testutil.SyncBuffer{}
	dsn := testutil.NewStateDSN(t)
	// The node identity's session advisory lock is cluster-global (schemas
	// only isolate rows), so the fixture's identity is unique to this test:
	// parallel package suites can never collide on it. The instance is a
	// per-process token, not a lock, so it stays fixed.
	nodeID := testutil.UniqueName(t, "node-1")
	st := testutil.OpenState(t, dsn, state.Options{NodeID: nodeID, Instance: "inst-1"})
	return &coordinatorEnv{
		st:  st,
		dsn: dsn,
		cfg: deployment.Config{
			State:          st,
			NodeID:         nodeID,
			InstanceID:     "inst-1",
			GitConfigPath:  filepath.Join(gitDir, "source.json"),
			GitCheckoutDir: filepath.Join(gitDir, "checkout"),
			GitSSHDir:      filepath.Join(gitDir, "ssh"),
			AppsDir:        t.TempDir(),
			Logger: slog.New(slog.NewTextHandler(logBuf,
				&slog.HandlerOptions{Level: slog.LevelDebug})),
		},
		log: logBuf,
	}
}

// readDeploymentNode returns the node's current progress row.
func readDeploymentNode(t *testing.T, env *coordinatorEnv) state.DeploymentNodeProgress {
	t.Helper()
	node, found, err := env.st.ReadDeploymentNode(context.Background(), env.cfg.NodeID)
	if err != nil || !found {
		t.Fatalf("ReadDeploymentNode = (%+v, %v, %v), want the seeded row", node, found, err)
	}
	return node
}

// waitDeploymentNode waits until the node-progress row satisfies pred. Each
// materialization attempt claims a fresh incarnation, so an incarnation
// increase is exactly one new attempt.
func waitDeploymentNode(
	t *testing.T, env *coordinatorEnv, what string,
	pred func(state.DeploymentNodeProgress) bool,
) state.DeploymentNodeProgress {
	t.Helper()
	var latest state.DeploymentNodeProgress
	testutil.WaitFor(t, 5*time.Second, what, func() bool {
		node, found, err := env.st.ReadDeploymentNode(context.Background(), env.cfg.NodeID)
		if err != nil || !found {
			return false
		}
		latest = node
		return pred(node)
	})
	return latest
}

// waitLog waits until the captured coordinator log contains substr. The log is
// written by the background loop, so this is the deterministic barrier for
// "a pass ran and reported X".
func waitLog(t *testing.T, env *coordinatorEnv, substr string) {
	t.Helper()
	testutil.WaitFor(t, 5*time.Second, "log to contain "+substr, func() bool {
		return strings.Contains(env.log.String(), substr)
	})
}

// logOccurrences counts how many times substr appears in the captured log.
func logOccurrences(log *testutil.SyncBuffer, substr string) int {
	return strings.Count(log.String(), substr)
}

// publishDesired commits one operator revision as the shared desired row.
func publishDesired(t *testing.T, st *state.State, commit, ref string) {
	t.Helper()
	result, err := st.PublishDeploymentDesired(context.Background(),
		state.DeploymentPublishRequest{
			Desired: state.DeploymentDesired{
				Commit:     commit,
				Repository: deployRepo,
				Ref:        ref,
				Publisher:  "test",
			},
			ExpectedGeneration: -1,
			AllowPinned:        true,
		})
	if err != nil || !result.Published {
		t.Fatalf("publish desired = (%+v, %v), want published", result, err)
	}
}

// seededApp is one per-app progress row to plant for the applied generation.
type seededApp struct {
	name        string
	fingerprint string
	templateID  string
	phase       string
	errMessage  string
}

// seedAppliedNode plants a node whose applied generation is fully materialized
// with the given per-app rows, mirroring the progress a previous run recorded.
func seedAppliedNode(
	t *testing.T,
	st *state.State,
	nodeID, instance string,
	generation int64,
	commit string,
	apps ...seededApp,
) {
	t.Helper()
	ctx := context.Background()
	acquired, err := st.AcquireDeploymentNode(ctx, nodeID, instance, generation,
		state.DeploymentNodeProgress{
			NodeID: nodeID, Generation: generation,
			Phase: state.DeploymentNodeMaterialized, Commit: commit,
		})
	if err != nil {
		t.Fatalf("seed acquire: %v", err)
	}
	if landed, err := st.RecordDeploymentNodeProgress(
		ctx, nodeID, generation, acquired.Incarnation,
		state.DeploymentNodeProgress{
			NodeID: nodeID, Generation: generation,
			AppliedGeneration:  generation,
			AppliedIncarnation: acquired.Incarnation,
			Phase:              state.DeploymentNodeMaterialized,
			Commit:             commit, AppliedCommit: commit,
		}); err != nil || !landed {
		t.Fatalf("seed node progress = (%v, %v)", landed, err)
	}
	for _, a := range apps {
		if landed, err := st.RecordDeploymentAppProgress(
			ctx, nodeID, a.name, generation, acquired.Incarnation,
			state.DeploymentAppProgress{
				NodeID: nodeID, App: a.name, Generation: generation,
				Instance: instance, Phase: a.phase,
				Fingerprint: a.fingerprint, TemplateIdentity: a.templateID,
				Commit: commit, Error: a.errMessage,
			}); err != nil || !landed {
			t.Fatalf("seed app progress %q = (%v, %v)", a.name, landed, err)
		}
	}
}

// writeCoordinatorApp materializes one valid app into dir and returns its
// content fingerprint plus template identity — the values authorize() computes
// from the same tree.
func writeCoordinatorApp(t *testing.T, appsDir, name string) (fingerprint, templateID string) {
	t.Helper()
	dir := filepath.Join(appsDir, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir app: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"),
		[]byte(coordinatorTemplate), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.js"),
		[]byte("export function hi(e, context){}\n"), 0o644); err != nil {
		t.Fatalf("write index: %v", err)
	}
	tmpl, err := app.ParseTemplate([]byte(coordinatorTemplate))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	fp, err := app.FingerprintApp(dir, tmpl)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	src, err := app.ReadTemplateSource(appsDir, name)
	if err != nil {
		t.Fatalf("template source: %v", err)
	}
	return fp, src.Identity
}

// findAppRow returns the persisted progress row for name at generation.
func findAppRow(
	t *testing.T, env *coordinatorEnv, generation int64, name string,
) state.DeploymentAppProgress {
	t.Helper()
	rows, err := env.st.ReadDeploymentAppProgress(
		context.Background(), env.cfg.NodeID, generation)
	if err != nil {
		t.Fatalf("ReadDeploymentAppProgress: %v", err)
	}
	for _, row := range rows {
		if row.App == name {
			return row
		}
	}
	t.Fatalf("no progress row for %q at generation %d (rows = %+v)", name, generation, rows)
	return state.DeploymentAppProgress{}
}

// requireZeroStartupSnapshot fails unless ObserveStartup returned no snapshot
// at all: an ownership or read failure must surface as an error, never as a
// snapshot (with or without an Error) that startup could consume or retry.
func requireZeroStartupSnapshot(t *testing.T, snapshot deployment.Snapshot) {
	t.Helper()
	if snapshot.Generation != 0 || snapshot.Commit != "" ||
		snapshot.Error != nil || snapshot.Authoritative ||
		len(snapshot.Fingerprints) != 0 || len(snapshot.Invalid) != 0 {
		t.Fatalf("snapshot = %+v, want the zero value (a failure must be an "+
			"error, not a consumable snapshot)", snapshot)
	}
}

// terminateStateBackend kills the state handle's pinned ownership backend from
// a separate administrative connection — the production ownership-loss event
// (a terminated backend or a dropped session) — while the handle's ordinary
// pool stays usable.
func terminateStateBackend(t *testing.T, env *coordinatorEnv) {
	t.Helper()
	pid := env.st.OwnerBackendPID()
	if pid <= 0 {
		t.Fatalf("owner backend PID = %d, want a pinned ownership backend", pid)
	}
	admin, err := sql.Open("pgx", env.dsn)
	if err != nil {
		t.Fatalf("open administrative connection: %v", err)
	}
	defer admin.Close()
	var terminated bool
	if err := admin.QueryRowContext(context.Background(),
		`SELECT pg_terminate_backend($1)`, pid,
	).Scan(&terminated); err != nil {
		t.Fatalf("terminate pinned ownership backend %d: %v", pid, err)
	}
	if !terminated {
		t.Fatalf("pg_terminate_backend(%d) = false, want the backend gone", pid)
	}
}

// installCoordinatorAppInsertFailure arms a schema-local BEFORE INSERT trigger
// that rejects exactly one named app, so a failure lands AFTER earlier app rows
// of the same transaction were already written and the rollback is decided by
// the database itself.
func installCoordinatorAppInsertFailure(t *testing.T, db *sql.DB, app string) {
	t.Helper()
	ctx := context.Background()
	stmts := []string{
		`CREATE FUNCTION relay_test_fail_deployment_app_insert() RETURNS trigger
		 LANGUAGE plpgsql AS $$
		 BEGIN
		 IF NEW.app_name = TG_ARGV[0] THEN
		  RAISE EXCEPTION 'injected deployment app insert failure for %', NEW.app_name;
		 END IF;
		 RETURN NEW;
		 END;
		 $$`,
		`CREATE TRIGGER relay_test_fail_deployment_app_insert
		 BEFORE INSERT ON deployment_apps
		 FOR EACH ROW EXECUTE FUNCTION relay_test_fail_deployment_app_insert(` +
			`'` + strings.ReplaceAll(app, "'", "''") + `')`,
	}
	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("install deployment app insert failure: %v", err)
		}
	}
}

// removeCoordinatorAppInsertFailure drops the injected app-insert fault so the
// identical retry can commit the full authorization.
func removeCoordinatorAppInsertFailure(t *testing.T, db *sql.DB) {
	t.Helper()
	stmts := []string{
		`DROP TRIGGER IF EXISTS relay_test_fail_deployment_app_insert
		 ON deployment_apps`,
		`DROP FUNCTION IF EXISTS relay_test_fail_deployment_app_insert()`,
	}
	for _, stmt := range stmts {
		if _, err := db.ExecContext(context.Background(), stmt); err != nil {
			t.Fatalf("remove deployment app insert failure: %v", err)
		}
	}
}

// loadAppsSeam fixes the loader's view of /apps: what the real loader would
// return for the tree under test, without a filesystem race between the seam
// and the check.
func loadAppsSeam(
	apps []app.App, issues []app.LoadIssue,
) func(string) ([]app.App, []app.LoadIssue, error) {
	return func(string) ([]app.App, []app.LoadIssue, error) {
		return apps, issues, nil
	}
}

// coordinatorAppFor builds the app.App the loader would return for a valid
// app directory under appsDir, carrying the raw-template identity of the
// exact bytes it parsed (as the real loader does).
func coordinatorAppFor(t *testing.T, appsDir, name string) app.App {
	t.Helper()
	tmpl, err := app.ParseTemplate([]byte(coordinatorTemplate))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	return app.App{
		Name: name, Dir: filepath.Join(appsDir, name), Template: tmpl,
		TemplateIdentity: app.TemplateIdentity([]byte(coordinatorTemplate)),
	}
}

// invalidBadRow is the persisted shape of a desired-but-unloadable app: a
// failed phase, no content fingerprint, and the materialized template identity.
func invalidBadRow(templateID string) seededApp {
	return seededApp{
		name: "bad", fingerprint: "", templateID: templateID,
		phase: state.DeploymentAppFailed, errMessage: "template invalid",
	}
}

// writeInvalidBad materializes "bad" with an unloadable template and returns
// the identity its bytes hash to — the value the authorization records.
func writeInvalidBad(t *testing.T, appsDir string) string {
	t.Helper()
	dir := filepath.Join(appsDir, "bad")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir bad: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"),
		[]byte("runtime: python9.9\n"), 0o644); err != nil {
		t.Fatalf("write invalid template: %v", err)
	}
	src, err := app.ReadTemplateSource(appsDir, "bad")
	if err != nil {
		t.Fatalf("template source bad: %v", err)
	}
	return src.Identity
}

// newDriftAuditEnv seeds an authoritative generation-1 authorization with a
// healthy authorized "fn" and, when badRow is non-nil, a desired-invalid "bad"
// row (the failed-empty-fingerprint class) built from the current tree.
func newDriftAuditEnv(
	t *testing.T, badRow func(appsDir string) seededApp,
) (*coordinatorEnv, app.App) {
	t.Helper()
	env := newCoordinatorEnv(t)
	fnFP, fnTID := writeCoordinatorApp(t, env.cfg.AppsDir, "fn")
	rows := []seededApp{{
		name: "fn", fingerprint: fnFP, templateID: fnTID,
		phase: state.DeploymentAppPending,
	}}
	if badRow != nil {
		rows = append(rows, badRow(env.cfg.AppsDir))
	}
	seedAppliedNode(t, env.st, env.cfg.NodeID, env.cfg.InstanceID, 1, commitOne, rows...)
	return env, coordinatorAppFor(t, env.cfg.AppsDir, "fn")
}

// healthcheckCoordinatorTemplate declares a service probe — the runtime-only
// configuration the content fingerprint deliberately excludes so probe edits
// never rebuild an image.
const healthcheckCoordinatorTemplate = `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
services:
  - name: web
    entrypoint: service.js
    port: 3000
    healthcheck:
      path: /health
`

// editedHealthcheckCoordinatorTemplate differs from
// healthcheckCoordinatorTemplate ONLY in its probe block.
const editedHealthcheckCoordinatorTemplate = `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
services:
  - name: web
    entrypoint: service.js
    port: 3000
    healthcheck:
      path: /ready
      interval: 30s
`

// headersHealthcheckCoordinatorTemplate differs from
// healthcheckCoordinatorTemplate ONLY by a request-headers block: the exact
// headers-only probe edit whose content fingerprint must stay put while the
// raw template identity moves.
const headersHealthcheckCoordinatorTemplate = `runtime: nodejs24.x
events:
  - handler: index.hi
    pattern:
      event_name: [INSERT]
services:
  - name: web
    entrypoint: service.js
    port: 3000
    healthcheck:
      path: /health
      headers:
        Host: api.internal
`

// writeHealthcheckApp materializes the healthcheck app into appsDir and returns
// its content fingerprint plus raw template identity.
func writeHealthcheckApp(t *testing.T, appsDir, raw string) (fingerprint, templateID string) {
	t.Helper()
	dir := filepath.Join(appsDir, "fn")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir app: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "template.yaml"), []byte(raw), 0o644); err != nil {
		t.Fatalf("write template: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.js"),
		[]byte("export function hi(e, context){}\n"), 0o644); err != nil {
		t.Fatalf("write index: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "service.js"),
		[]byte("setInterval(() => {}, 1<<30);\n"), 0o644); err != nil {
		t.Fatalf("write service: %v", err)
	}
	tmpl, err := app.ParseTemplate([]byte(raw))
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	fp, err := app.FingerprintApp(dir, tmpl)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	src, err := app.ReadTemplateSource(appsDir, "fn")
	if err != nil {
		t.Fatalf("template source: %v", err)
	}
	return fp, src.Identity
}

// readHealthcheckIdentities recomputes the on-disk fingerprint without
// rewriting the app files.
func readHealthcheckIdentities(t *testing.T, appsDir string) (fingerprint, templateID string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(appsDir, "fn", "template.yaml"))
	if err != nil {
		t.Fatalf("read template: %v", err)
	}
	tmpl, err := app.ParseTemplate(data)
	if err != nil {
		t.Fatalf("parse template: %v", err)
	}
	fp, err := app.FingerprintApp(filepath.Join(appsDir, "fn"), tmpl)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	src, err := app.ReadTemplateSource(appsDir, "fn")
	if err != nil {
		t.Fatalf("template source: %v", err)
	}
	return fp, src.Identity
}

// skipWithoutPosixPermissions guards permission-based failure injection: it
// only defines behavior where read permission is enforced.
func skipWithoutPosixPermissions(t *testing.T) {
	t.Helper()
	if goruntime.GOOS == "windows" {
		t.Skip("permission-based failure injection is not portable on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("running as uid 0: read permission is not enforced")
	}
}
