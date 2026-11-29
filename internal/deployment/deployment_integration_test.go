//go:build integration

package deployment

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"relay/internal/app"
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
	cfg Config
	log *bytes.Buffer
}

// newCoordinatorEnv builds ONE state handle shared by the test and the
// coordinator, plus a config over fresh temp directories and a capturing
// logger. The package-local residual tests drive every pass synchronously
// (private syncOnce/checkDrift seams), so a plain buffer is safe here; the
// black-box suite in tests/integration/deployment logs through testutil's
// SyncBuffer under the running loop.
func newCoordinatorEnv(t *testing.T) *coordinatorEnv {
	t.Helper()
	gitDir := t.TempDir()
	logBuf := &bytes.Buffer{}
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
		cfg: Config{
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

// TestKickCoalescesAndIsNilSafe pins the kick channel contract: repeated kicks
// before the loop drains the channel coalesce into one pending request, and a
// nil coordinator never panics. The pending-signal state is the coordinator's
// private buffered wake channel (c.kick), which no exported API exposes or
// observes, so this test remains a package-local integration exception; the
// behavioral half — a wake queued during an active pass is not lost — lives in
// tests/integration/deployment.
func TestKickCoalescesAndIsNilSafe(t *testing.T) {
	var nilCoordinator *Coordinator
	nilCoordinator.Kick()
	nilCoordinator.ReportDrift("fn", "reason")

	c := New(Config{})
	c.Kick()
	c.Kick()
	select {
	case <-c.kick:
	default:
		t.Fatal("Kick did not enqueue a rematerialization request")
	}
	select {
	case <-c.kick:
		t.Fatal("repeated kicks before a drain must coalesce into one request")
	default:
	}
}
