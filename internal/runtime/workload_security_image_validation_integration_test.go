//go:build integration

// Package-local image-archive validation test: the subject is the
// preparation-time archive scan (validatePreparedExecutionImage /
// requireValidatedExecutionImage) and its cache-only create-path refusal, which
// have no exported equivalent. The real-daemon service and execution behavior
// around /tmp targets is covered black-box in tests/integration/runtime.
package runtime

import (
	"context"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/client"

	"relay/internal/testutil"
)

// TestIntegrationImageValidationRejectsHostileTmpTargets proves the baseline
// /tmp target validation against REAL daemon image archives: the scripted
// fixtures cannot prove the daemon's actual save format. A real image whose
// /tmp is a symlink — which Docker would follow when mounting the anonymous
// volume, redirecting it over /etc despite ReadonlyRootfs — and a real image
// with no /tmp at all both fail closed before any container exists. The
// execution half runs through the preparation-time seam (the only execution
// path that streams archives — creates are cache-only) and then proves the
// create path refuses closed on the unvalidated content; a normal image passes
// preparation and feeds the create path its cache entry.
//
// The execution path is driven through the Manager's seams directly: the full
// createExecutionContainer entry requires a provisioned control network whose
// route proof needs a Linux Docker host (see
// ensureControlNetwork), so this test deliberately avoids newManager and runs
// on hosts where those manager-driven integration tests cannot.
func TestIntegrationImageValidationRejectsHostileTmpTargets(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	// ImageSave responses are counted so the cache-only create-path checks can
	// prove they never stream an archive on the real daemon.
	var imageSaves atomic.Int32
	m := &Manager{
		cli:    imageSaveCountingClient(t, &imageSaves),
		log:    testutil.DiscardLogger(),
		nodeID: "test-node",
	}

	buildFixture := func(name, dockerfile string) string {
		ref := "relay-test-tmp-target-" + name + "-" +
			strconv.FormatInt(time.Now().UnixNano(), 36)
		buildTestImage(ctx, t, ref, dockerfile)
		t.Cleanup(func() {
			cc, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer ccancel()
			cleanupImage(cli, cc, ref)
		})
		return ref
	}
	symlinkImage := buildFixture("symlink", `FROM alpine:3.20
RUN rm -rf /tmp && ln -s /etc /tmp
CMD ["sleep", "3600"]
`)
	missingImage := buildFixture("missing", `FROM alpine:3.20
RUN rm -rf /tmp
CMD ["sleep", "3600"]
`)
	normalImage := buildFixture("normal", `FROM alpine:3.20
CMD ["sleep", "3600"]
`)

	for _, tc := range []struct{ name, image, want string }{
		{"symlinked /tmp fails closed", symlinkImage,
			`redirected through symlink "/tmp"`},
		{"missing /tmp fails closed", missingImage,
			`must already exist as a directory`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Service path: the full StartService create path against the
			// real archive.
			_, err := m.StartService(ctx, ServiceSpec{
				App: "svc-tmp-target", Name: "web", SourceRef: tc.image,
				Image: tc.image, Port: 8080,
			}, 0)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("StartService error = %v, want it to contain %q",
					err, tc.want)
			}
			// Execution path: preparation-time validation — the only
			// execution path that streams the archive — rejects against the
			// real daemon archive, before any create.
			if err := m.validatePreparedExecutionImage(
				ctx, "svc-tmp-target", tc.image,
			); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validatePreparedExecutionImage error = %v, want it to contain %q",
					err, tc.want)
			}
			// The create path is cache-only: with the failed validation never
			// cached, it must refuse the unvalidated content WITHOUT streaming
			// the archive on the invocation context.
			savesBefore := imageSaves.Load()
			if _, err := m.requireValidatedExecutionImage(ctx, tc.image); err == nil ||
				!strings.Contains(err.Error(),
					"has no completed preparation-time /tmp validation") {
				t.Fatalf("requireValidatedExecutionImage error = %v, want the fail-closed refusal", err)
			}
			if streamed := imageSaves.Load() - savesBefore; streamed != 0 {
				t.Fatalf("ImageSave calls during the create-path check = %d, want 0 "+
					"(the cache-only create must never stream the archive)", streamed)
			}
		})
	}

	// Both rejections happened before ContainerCreate: the daemon never held a
	// container for this app.
	containers, err := cli.ContainerList(ctx, client.ContainerListOptions{All: true})
	if err != nil {
		t.Fatalf("list containers: %v", err)
	}
	for _, listed := range containers.Items {
		if listed.Labels[labelApp] == "svc-tmp-target" {
			t.Fatalf("rejected service still has container %s", listed.ID)
		}
	}

	t.Run("image with a real /tmp directory passes", func(t *testing.T) {
		// Preparation validates against the real archive and seeds the cache...
		if err := m.validatePreparedExecutionImage(
			ctx, "svc-tmp-target", normalImage,
		); err != nil {
			t.Fatalf("preparation-time validation of a normal image: %v", err)
		}
		// ...and the execution create path consumes that exact cache entry
		// without streaming the archive itself.
		savesBefore := imageSaves.Load()
		id, err := m.requireValidatedExecutionImage(ctx, normalImage)
		if err != nil {
			t.Fatalf("create-path check after preparation: %v", err)
		}
		if !strings.HasPrefix(id, "sha256:") {
			t.Fatalf("validated image ID = %q, want an immutable sha256 ID", id)
		}
		if streamed := imageSaves.Load() - savesBefore; streamed != 0 {
			t.Fatalf("ImageSave calls during the create-path check = %d, want 0", streamed)
		}
	})
}
