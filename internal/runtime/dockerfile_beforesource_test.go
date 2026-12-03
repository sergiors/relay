//go:build !integration && !e2e

package runtime

import (
	"io/fs"
	"strings"
	"testing"

	"relay/internal/runtime/plan"
)

// beforeSourceFixturePlan exercises every phase marker the renderer partitions
// on: a runtime tool, a BeforeSource plan file, a regular plan file,
// BeforeSourceInstall and Install commands, user setup, the runtime user, and
// the entrypoint.
func beforeSourceFixturePlan() plan.BuildPlan {
	return plan.BuildPlan{
		BaseImage: "python:3.14-slim",
		WorkDir:   "/app",
		CopyOwner: "10001:10001",
		Files: []plan.File{
			{Path: "/relay/bootstrap.py", Content: []byte("boot"), Mode: fs.FileMode(0o644)},
			{
				Path:         "/relay/otel/package.json",
				Content:      []byte("{}"),
				Mode:         fs.FileMode(0o644),
				BeforeSource: true,
			},
			{Path: "/relay/runtime-metadata.json", Content: []byte("{}"), Mode: fs.FileMode(0o644)},
		},
		RuntimeTools: []plan.RuntimeTool{{
			From:        "ghcr.io/astral-sh/uv:0.12.17",
			Source:      "/uv",
			Destination: "/usr/local/bin/uv",
		}},
		BeforeSourceInstall: []string{"uv pip install --system --no-cache 'opentelemetry-api>=1.16,<2'"},
		Install:             []string{"esbuild --bundle /app/src/order.ts"},
		UserSetup:           "groupadd -g 10001 app && echo setup-runtime-user",
		User:                "10001:10001",
		Entrypoint:          []string{"python", "-u", "/relay/bootstrap.py"},
	}
}

// TestRenderDockerfileBakedRunsSourceIndependentWorkBeforeCopy pins the baked
// partition byte-for-byte: runtime tool and user setup first, then the
// BeforeSource plan file, then the BeforeSourceInstall command, then the whole
// source COPY, and only then the remaining plan files and the Install command,
// closing with USER and ENTRYPOINT. Only a source-only edit invalidates the
// source COPY and everything after it; every earlier layer stays cached.
func TestRenderDockerfileBakedRunsSourceIndependentWorkBeforeCopy(t *testing.T) {
	p := beforeSourceFixturePlan()

	want := `FROM python:3.14-slim
WORKDIR /app
COPY --from=ghcr.io/astral-sh/uv:0.12.17 /uv /usr/local/bin/uv
RUN groupadd -g 10001 app && echo setup-runtime-user
COPY --chown=10001:10001 relay/otel/package.json /relay/otel/
RUN uv pip install --system --no-cache 'opentelemetry-api>=1.16,<2'
COPY --chown=10001:10001 . /app
COPY --chown=10001:10001 relay/bootstrap.py /relay/
COPY --chown=10001:10001 relay/runtime-metadata.json /relay/
RUN esbuild --bundle /app/src/order.ts
USER 10001:10001
ENTRYPOINT ["python", "-u", "/relay/bootstrap.py"]
`
	if got := mustRenderDockerfile(t, p); got != want {
		t.Errorf("baked dockerfile mismatch.\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
	if baked, flagged := mustRenderDockerfile(t, p), mustRenderDockerfileWithSource(t, p, true); baked != flagged {
		t.Errorf("renderDockerfile must stay byte-identical to copySource=true.\n--- got ---\n%s\n--- want ---\n%s", baked, flagged)
	}
}

// TestRenderDockerfileSourceMountedKeepsHistoricalOrderWithPhaseMarkers pins
// the source-mounted (HOT_RELOAD) rendering of the SAME plan byte-for-byte:
// there is no source COPY, so the phase markers may not reorder anything —
// every plan file keeps its plan order, the runtime tool follows them, the
// commands run in their historical position, and user setup stays last before
// USER. This is what keeps a source-mounted image's rendered identity stable
// when a plan gains BeforeSource markers.
func TestRenderDockerfileSourceMountedKeepsHistoricalOrderWithPhaseMarkers(t *testing.T) {
	p := beforeSourceFixturePlan()

	want := `FROM python:3.14-slim
WORKDIR /app
COPY --chown=10001:10001 relay/bootstrap.py /relay/
COPY --chown=10001:10001 relay/otel/package.json /relay/otel/
COPY --chown=10001:10001 relay/runtime-metadata.json /relay/
COPY --from=ghcr.io/astral-sh/uv:0.12.17 /uv /usr/local/bin/uv
RUN uv pip install --system --no-cache 'opentelemetry-api>=1.16,<2'
RUN esbuild --bundle /app/src/order.ts
RUN groupadd -g 10001 app && echo setup-runtime-user
USER 10001:10001
ENTRYPOINT ["python", "-u", "/relay/bootstrap.py"]
`
	if got := mustRenderDockerfileWithSource(t, p, false); got != want {
		t.Errorf("source-mounted dockerfile mismatch.\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
}

// TestRenderDockerfileBakedRejectsBeforeSourceInsideSourceCopy pins the guard a
// baked image needs: a BeforeSource file whose destination the later whole-tree
// source COPY would overwrite is rejected. The comparison is POSIX and
// component-aware, so a sibling such as /app2 stays a sibling of /app, not a
// child, and a generated file outside WorkDir remains valid.
func TestRenderDockerfileBakedRejectsBeforeSourceInsideSourceCopy(t *testing.T) {
	for _, tc := range []struct {
		name    string
		workDir string
		path    string
		wantErr string
	}{
		{name: "at source root", workDir: "/app", path: "/app/package.json", wantErr: "overwritten by the source COPY"},
		{name: "file is source root", workDir: "/app", path: "/app", wantErr: "overwritten by the source COPY"},
		{name: "under source root", workDir: "/app", path: "/app/relay/config.json", wantErr: "overwritten by the source COPY"},
		{name: "root source copy", workDir: "", path: "/relay/bootstrap.py", wantErr: "overwritten by the source COPY"},
		{name: "trailing separator workdir", workDir: "/app/", path: "/app/package.json", wantErr: "overwritten by the source COPY"},
		{name: "sibling boundary", workDir: "/app", path: "/app2/bootstrap.py"},
		{name: "prefix boundary", workDir: "/app", path: "/application/x"},
		{name: "outside workdir", workDir: "/app", path: "/relay/otel/package.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := plan.BuildPlan{
				BaseImage: "example:1",
				WorkDir:   tc.workDir,
				Files: []plan.File{{
					Path:         tc.path,
					Content:      []byte("{}"),
					BeforeSource: true,
				}},
			}

			df, err := renderDockerfile(p)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("renderDockerfile = (%q, %v), want error containing %q", df, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("renderDockerfile: %v", err)
			}
			if !strings.Contains(df, "COPY "+strings.TrimPrefix(tc.path, "/")) {
				t.Errorf("rendered dockerfile missing the accepted BeforeSource COPY:\n%s", df)
			}
		})
	}
}

// TestRenderDockerfileSourceMountedAllowsBeforeSourceInsideWorkDir pins the
// guard's scope: a source-mounted plan has no source COPY, so a BeforeSource
// destination under WorkDir cannot be overwritten and the historical order must
// render unchanged.
func TestRenderDockerfileSourceMountedAllowsBeforeSourceInsideWorkDir(t *testing.T) {
	p := plan.BuildPlan{
		BaseImage: "example:1",
		WorkDir:   "/app",
		Files: []plan.File{
			{Path: "/app/package.json", Content: []byte("{}"), BeforeSource: true},
			{Path: "/relay/bootstrap.py", Content: []byte("x")},
		},
	}

	want := `FROM example:1
WORKDIR /app
COPY app/package.json /app/
COPY relay/bootstrap.py /relay/
`
	if got := mustRenderDockerfileWithSource(t, p, false); got != want {
		t.Errorf("source-mounted dockerfile mismatch.\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
	if _, err := renderDockerfile(p); err == nil {
		t.Fatal("baked render must reject the same destination the source COPY would overwrite")
	}
}
