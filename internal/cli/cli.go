// Package cli builds the relay command tree on github.com/urfave/cli/v3. It
// owns parsing and native help only; the long-running runtime lifecycle lives
// in internal/worker (see `relay start`). Errors are RETURNED, never printed or
// turned into os.Exit here: cmd/main.go prints the returned error exactly once
// and owns the process exit. Run receives the context from main, so signal
// cancellation propagates into ctx-aware paths like the worker health query.
package cli

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"

	"github.com/urfave/cli/v3"

	"relay/internal/app"
	"relay/internal/config"
	"relay/internal/dlq"
	"relay/internal/git"
	"relay/internal/processlock"
	"relay/internal/runtime"
	"relay/internal/secrets"
	"relay/internal/state"
	"relay/internal/worker"
)

// OpenDLQStore resolves and opens the durable DLQ store for one `relay dlq`
// command, returning the store and a cleanup func. The DLQ is persisted in
// PostgreSQL, so this opener needs DATABASE_URL but never starts or contacts the
// worker process; it deliberately reuses the same state opener semantics as the
// other administrative commands. It is an app seam so the command tree never
// reads environment variables or constructs clients itself, and tests (or an
// embedding host) can inject a fake without mutable globals.
type OpenDLQStore func(ctx context.Context, logger *slog.Logger) (store dlq.Store, cleanup func(), err error)

// StartRun is the narrow seam `relay start` delegates to for the long-running
// Relay lifecycle. ctx is owned by the caller: it carries signal cancellation
// into the runtime, and the lifecycle returns once it is cancelled. It blocks
// until the runtime stops and returns any startup/runtime failure unchanged,
// which cmd/main.go prints (exactly once) while it owns process exit.
// Production wires worker.Run; tests inject a fake runner directly, so the
// command's dispatch is observed without a package-level hook and without
// launching the runtime.
type StartRun func(ctx context.Context, logger *slog.Logger) error

// OpenState opens the state database for the administrative commands (`app`,
// `stats`, `git sync`, and `deploy`). It is a lazy seam: it is called only by
// commands that need the database, so other commands work with no DATABASE_URL
// configured. It returns the handle and a cleanup func. Production wires
// openPostgresState (config.LoadDatabaseURL + state.Open); tests (or an embedding
// host) inject an isolated handle.
type OpenState func(ctx context.Context) (*state.State, func(), error)

// RuntimeImageResolver resolves one configured base-image reference to the
// registry metadata Relay needs for a pin. The interface keeps the CLI
// transport-independent: production uses the Docker Engine Distribution API
// (internal/runtime.DistributionResolver), while tests and embedders can supply
// a fake without a Docker daemon or network.
type RuntimeImageResolver interface {
	ResolveBaseImage(ctx context.Context, imageRef string) (runtime.BaseImageResolution, error)
}

// OpenRuntimeImageResolver opens the registry-metadata resolver for one
// `relay runtime check` or `relay runtime update` invocation and returns a
// cleanup func. It is lazy: `runtime ls` and `runtime inspect` never call it, so
// they need no Docker connection. Tests inject a fake resolver that never
// contacts a daemon or registry.
type OpenRuntimeImageResolver func(
	ctx context.Context,
) (resolver RuntimeImageResolver, cleanup func(), err error)

// ImageProvenanceLookup reads the diagnostic build provenance recorded on one
// local app image. It is a lazy seam: `app inspect` calls it only when the app
// has an active image, and any lookup failure is rendered as unavailable
// provenance rather than failing the command. Production reads the image labels
// through the local Docker Engine; tests inject a fake without Docker.
type ImageProvenanceLookup func(
	ctx context.Context, image string,
) (runtime.ImageProvenance, error)

// PoolSnapshotProvider is the optional in-process source of live warm-container
// pool gauges for `relay app inspect`. It reports whether the named app has a
// live pool in this process and, when it does, the current gauge reading. It
// supplies ONLY the live gauges: the cumulative acquire/discard counters always
// come from the persisted per-app stats row.
type PoolSnapshotProvider func(name string) (runtime.PoolSnapshot, bool)

// ServicePublicationLoader resolves the effective SERVICE_BIND_ADDR and
// SERVICE_ADVERTISE_ADDR for `relay app inspect`, which must know whether
// host publication is configured before deciding to render live endpoints. It
// returns empty addresses when publication is disabled. Production:
// config.LoadServicePublication. Tests inject fixed values.
type ServicePublicationLoader func() (bindAddr, advertiseAddr string, err error)

// Dependencies carries the CLI's injectable process seams: the filesystem
// locations plus the state-database and DLQ-store openers the administrative
// commands need, and the optional in-process runtime-pool provider and git sync
// transport override. Production wires the immutable defaults via
// DefaultDependencies, while tests (and any embedding host) construct their own.
// It deliberately replaces package-level mutable variables, so a command's paths
// and connections come from its construction rather than from global state.
type Dependencies struct {
	// OpenState opens the PostgreSQL state database used by `app`, `stats`,
	// `git sync`, and `deploy`. Read paths include `app inspect`, stats, and
	// `deploy status`; `stats reset`, `git sync`, and deploy rollback/pin/unpin
	// write. Production: openPostgresState.
	OpenState OpenState
	// OpenRuntimeImageResolver opens the Docker Engine-backed registry resolver
	// used by `relay runtime check` (read-only) and `relay runtime update`
	// (persisting). It is lazy, so `runtime ls` and `runtime inspect` never
	// contact Docker or a registry. Production: openDistributionResolver. Tests
	// inject a transport-free fake.
	OpenRuntimeImageResolver OpenRuntimeImageResolver
	// ReadImageProvenance reads the provenance labels of the app's ACTIVE
	// image for `app inspect`. It is lazy: inspect skips it when the app has no
	// active image, so a pending app needs no Docker connection. A lookup error
	// is presented as unavailable provenance; it never fails inspect.
	// Production: readDockerImageProvenance. Tests inject a transport-free
	// fake.
	ReadImageProvenance ImageProvenanceLookup
	// SocketPath is the live worker control socket: `relay health` dials it to
	// ask whether the running worker is healthy (worker readiness plus live
	// dependency health), `relay app inspect` dials it for the live
	// runtime-pool gauges, `relay app invoke` and `relay dlq replay` dial
	// it to run against the live runtime, and a running `relay stats reset`
	// dials it to reset the worker's statistics. Production: worker.SocketPath.
	SocketPath string
	// PoolSnapshotProvider optionally resolves an app's live warm-container
	// pool gauges in-process, avoiding a socket round trip. It takes precedence
	// over SocketPath, which remains the fallback when it is nil or reports no
	// live pool. Nil in production (the standalone CLI); an embedding host or a
	// test may set it. It never supplies the cumulative counters.
	PoolSnapshotProvider PoolSnapshotProvider
	// LoadServicePublication resolves the effective service host-publication
	// settings so `app inspect` renders live endpoints only when publication is
	// configured. Production: config.LoadServicePublication. Tests inject fixed
	// values.
	LoadServicePublication ServicePublicationLoader
	// LockPath is the process-level lock file `relay start` holds for its
	// lifetime; its parent directory is created before the lock is acquired.
	// Production: processlock.DefaultPath.
	LockPath string
	// GitConfigPath is the persisted git-sync config file the `relay git`
	// commands read and write. Production: git.ConfigPath.
	GitConfigPath string
	// GitCheckoutDir is the managed source checkout `relay git sync` clones
	// into, `relay git status` inspects, and `relay git remove` deletes.
	// Production: git.CheckoutDir.
	GitCheckoutDir string
	// GitSSHDir is the root holding Relay's SSH deploy key: `relay git keygen`
	// writes it and `relay git sync` authenticates with it. Production:
	// git.SSHDir.
	GitSSHDir string
	// GitAppsDir is the materialized applications root `relay git sync` writes
	// into. Production: app.Dir.
	GitAppsDir string
	// GitCloneURL overrides the transport source `relay git sync` actually
	// clones or fetches from, mirroring git.SyncOptions.CloneURL. It is empty
	// in production, where sync uses the persisted, validated SSH repository.
	// It is never persisted: the config's Repository always remains the
	// validated SSH URL. Tests point it at a local repository so a real sync
	// runs with no SSH and no network.
	GitCloneURL string
	// SecretsDir is the local secret-store directory the `relay secret`
	// commands read and write. Production: secrets.SecretsDir.
	SecretsDir string
	// OpenSecretProvider constructs the active secret provider for
	// `relay secret ls`. It is lazy: `secret set` and `secret rm` validate the
	// selected provider without constructing a client or touching the network.
	// Nil uses the production configuration loader; production wires
	// openConfiguredSecretProvider, and tests may inject a fake.
	OpenSecretProvider func(localDir string) (secrets.Provider, error)
	// Start runs the long-running Relay lifecycle `relay start` delegates to.
	// Production: worker.Run.
	Start StartRun
	// OpenDLQ opens the PostgreSQL DLQ store for the `relay dlq` commands. It is
	// called lazily, only by those commands, so every other command works with no
	// DATABASE_URL configured. Production: openPostgresDLQStore.
	OpenDLQ OpenDLQStore
}

// DefaultDependencies returns the fixed production seams: the filesystem
// locations, the worker lifecycle, and the config-driven state- and DLQ-store
// openers. The in-process pool provider and git clone URL stay at their zero
// values, so inspect uses the worker socket and git sync uses the persisted
// repository. The referenced constants stay immutable application conventions;
// there are no environment overrides or setters.
func DefaultDependencies() Dependencies {
	return Dependencies{
		OpenState:                openPostgresState,
		OpenRuntimeImageResolver: openDistributionResolver,
		ReadImageProvenance:      readDockerImageProvenance,
		SocketPath:               worker.SocketPath,
		LoadServicePublication:   config.LoadServicePublication,
		LockPath:                 processlock.DefaultPath,
		GitConfigPath:            git.ConfigPath,
		GitCheckoutDir:           git.CheckoutDir,
		GitSSHDir:                git.SSHDir,
		GitAppsDir:               app.Dir,
		SecretsDir:               secrets.SecretsDir,
		OpenSecretProvider:       openConfiguredSecretProvider,
		Start:                    worker.Run,
		OpenDLQ:                  openPostgresDLQStore,
	}
}

// openPostgresState is the production OpenState: it resolves the state DSN from
// DATABASE_URL (without requiring any REDIS_* configuration, so the admin
// commands work against a database-only environment) and opens a bounded
// PostgreSQL handle. A missing DATABASE_URL or an unreachable database is a
// clear error the command returns; the CLI's read/render paths never panic on a
// missing database.
func openPostgresState(ctx context.Context) (*state.State, func(), error) {
	dsn, err := config.LoadDatabaseURL()
	if err != nil {
		return nil, nil, fmt.Errorf("database: %w", err)
	}
	st, err := state.Open(ctx, state.Options{
		DSN:             dsn,
		Logger:          slog.New(slog.NewTextHandler(os.Stderr, nil)),
		MaxOpenConns:    config.DefaultDatabaseMaxOpenConns,
		MaxIdleConns:    config.DefaultDatabaseMaxIdleConns,
		ConnMaxLifetime: config.DefaultDatabaseConnMaxLifetime,
		ConnMaxIdleTime: config.DefaultDatabaseConnMaxIdleTime,
		ConnectTimeout:  config.DefaultDatabaseConnectTimeout,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("open state: %w", err)
	}
	return st, func() { _ = st.Close() }, nil
}

// New constructs the fully configured root relay command. logger is the process
// logger relay start hands to the worker; writer is set on the root and
// propagated to subcommands (urfave inherits nil Reader/Writer/ErrWriter from
// the parent); deps supplies the injected filesystem locations. New does not
// execute the CLI, create a context, or exit.
//
// The silent ExitErrHandler MUST stay set: urfave's default HandleExitCoder
// would print the error and call os.Exit itself, but printing belongs exactly
// once to cmd/main.go.
func New(logger *slog.Logger, writer io.Writer, deps Dependencies) *cli.Command {
	return &cli.Command{
		Name:            "relay",
		Usage:           "Run event-driven apps",
		HideHelpCommand: true,
		HideVersion:     true,
		Writer:          writer,
		ExitErrHandler:  func(context.Context, *cli.Command, error) {},
		Commands: []*cli.Command{
			startCommand(logger, deps),
			appCommand(deps),
			appsCommand(deps),
			dlqCommand(logger, deps),
			secretCommand(deps),
			gitCommand(deps),
			deployCommand(deps),
			statsCommand(deps),
			healthCommand(deps),
			runtimeCommand(deps),
		},
		Action: func(ctx context.Context, cmd *cli.Command) error {
			if !cmd.Args().Present() {
				return cli.ShowAppHelp(cmd)
			}

			return fmt.Errorf(
				"relay: unknown command: relay %s\n\nRun 'relay --help' for more information",
				cmd.Args().First(),
			)
		},
	}
}

// Run executes the root command tree against args. args includes the program
// name; urfave's parser consumes it. Run neither prints the error nor exits:
// it returns the tree's error to cmd/main.go, which prints and exits once. It
// wires the production filesystem defaults; tests construct New with temp paths
// instead of calling Run.
func Run(ctx context.Context, args []string, logger *slog.Logger) error {
	return New(logger, os.Stdout, DefaultDependencies()).Run(ctx, args)
}
