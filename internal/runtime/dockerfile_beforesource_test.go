//go:build !integration && !e2e

package runtime

import (
	"io/fs"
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
