//go:build !integration && !e2e

package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/moby/moby/client"
)

// An app image built FROM a dependency layer must fold the dependency
// reference into its identity: the tag is what the reuse probe compares, so a
// changed dependency manifest with an unchanged source fingerprint must yield
// a new tag instead of retagging one reference over an old dependency image.
// The dependency-less unpinned path keeps the historical tag byte-for-byte,
// and pinned identities keep folding digest, configured source, and dependency.

// TestImageIdentityWithSelectionFoldsUnpinnedDependency pins the app-image
// identity of an UNPINNED dependency-backed build: the same inputs are
// deterministic, two different dependency references under one source
// fingerprint must never share an identity (the historical collision), a
// dependency-less unpinned fold stays the historical base byte-for-byte, and
// the pinned fold keeps separating by digest, configured source, and
// dependency reference.
func TestImageIdentityWithSelectionFoldsUnpinnedDependency(t *testing.T) {
	base := strings.Repeat("a", 64)

	t.Run("deterministic for identical inputs", func(t *testing.T) {
		depX := imageIdentityWithSelection(base, imageSelection{}, "relay-dep-x")
		if again := imageIdentityWithSelection(base, imageSelection{}, "relay-dep-x"); depX != again {
			t.Fatalf("unpinned dependency-backed identity is not deterministic: %s != %s", depX, again)
		}
	})

	t.Run("distinct dependency refs give distinct identities", func(t *testing.T) {
		depX := imageIdentityWithSelection(base, imageSelection{}, "relay-dep-x")
		depY := imageIdentityWithSelection(base, imageSelection{}, "relay-dep-y")
		if depX == base || depY == base {
			t.Fatalf("a dependency-backed identity must fold the dependency reference, got base %q for x=%q y=%q",
				base, depX, depY)
		}
		if depX == depY {
			t.Fatalf("one source fingerprint with different dependency refs collided on %q", depX)
		}
	})

	t.Run("dependency-less unpinned stays the historical base", func(t *testing.T) {
		if got := imageIdentityWithSelection(base, imageSelection{}, ""); got != base {
			t.Fatalf("unpinned dependency-less fold = %q, want the base unchanged", got)
		}
	})

	t.Run("pinned semantics unchanged", func(t *testing.T) {
		pinned := imageSelection{sourceImage: "python:3.14-slim", digest: pinnedDigestA}
		got := imageIdentityWithSelection(base, pinned, "relay-dep-x")
		if again := imageIdentityWithSelection(base, pinned, "relay-dep-x"); got != again {
			t.Fatalf("pinned identity is not deterministic: %s != %s", got, again)
		}
		if got == base {
			t.Fatal("a pinned identity must fold the pin, got the base unchanged")
		}
		separation := map[string]string{
			"dependency ref": imageIdentityWithSelection(base, pinned, "relay-dep-y"),
			"digest": imageIdentityWithSelection(base,
				imageSelection{sourceImage: pinned.sourceImage, digest: pinnedDigestB}, "relay-dep-x"),
			"source image": imageIdentityWithSelection(base,
				imageSelection{sourceImage: "python:3.15-slim", digest: pinned.digest}, "relay-dep-x"),
		}
		for what, other := range separation {
			if other == got {
				t.Errorf("changing the %s must change the pinned identity", what)
			}
		}
	})
}

// TestPrepareGitignoredManifestChangeRotatesUnpinnedAppImage is the
// manager-level regression for the unpinned dependency-backed identity
// collision: the dependency manifest is excluded from the source fingerprint by
// the app's .gitignore, so editing requirements.txt keeps Prepared.Fingerprint
// stable while the content-addressed dependency reference changes. The second
// preparation must then issue a new dependency build AND a new app-image build
// under a fresh tag whose Dockerfile builds FROM the new dependency — never
// reuse or retag the previous app image, whose FROM still names the old layer.
func TestPrepareGitignoredManifestChangeRotatesUnpinnedAppImage(t *testing.T) {
	dir := t.TempDir()
	fn := pythonHandlerFixture(t, dir, "dep-manifest-rotate", true)
	writeFixtureFile(t, dir, ".gitignore", "requirements.txt\n")

	fp := fpOf(t, dir)
	bootstrap := bootstrapForTest(t, fn)
	depV1 := expectedPinnedDependencyRef(t, fn, imageSelection{})

	cl, builds := newReuseAwareCaptureScripts(t, bootstrap)
	m := newLifecycleManager(t, cl, context.Background())

	// First preparation: the dependency build, then the app build FROM it.
	p1, err := m.Prepare(context.Background(), fn)
	if err != nil {
		t.Fatalf("first prepare: %v", err)
	}
	if len(*builds) != 2 {
		t.Fatalf("first preparation issued %d builds, want exactly the dependency and app builds", len(*builds))
	}
	depBuild1, appBuild1 := (*builds)[0], (*builds)[1]
	if p1.Dependency != depV1 || depBuild1.tag != depV1 {
		t.Fatalf("first dependency = %q (build tag %q), want the content-addressed %q",
			p1.Dependency, depBuild1.tag, depV1)
	}
	if appBuild1.tag != p1.Image {
		t.Fatalf("first app build tagged %q, want the prepared image %q", appBuild1.tag, p1.Image)
	}
	if want := "FROM " + depV1 + "\n"; !strings.HasPrefix(appBuild1.dockerfile(t), want) {
		t.Fatalf("first app Dockerfile = %q, want FROM %q", appBuild1.dockerfile(t), want)
	}
	if p1.Fingerprint != fp {
		t.Fatalf("first fingerprint = %q, want the source identity %q", p1.Fingerprint, fp)
	}

	// Dependency-only change: requirements.txt is gitignored, so neither the
	// source fingerprint nor the bootstrap identity the reuse probe compares
	// may move — the ONLY rotating input is the dependency reference.
	writeFixtureFile(t, dir, "requirements.txt", "six==1.16.0\nrequests==2.32.0\n")
	if got := fpOf(t, dir); got != fp {
		t.Fatalf("the gitignored manifest edit changed the source fingerprint: %q != %q", got, fp)
	}
	if got := bootstrapForTest(t, fn); got != bootstrap {
		t.Fatalf("the gitignored manifest edit changed the bootstrap identity: %q != %q", got, bootstrap)
	}
	depV2 := expectedPinnedDependencyRef(t, fn, imageSelection{})
	if depV2 == depV1 {
		t.Fatal("fixture precondition: the manifest edit must yield a new dependency reference")
	}

	// Second preparation: a new dependency build and a NEW app image tag whose
	// Dockerfile builds FROM the new dependency.
	p2, err := m.Prepare(context.Background(), fn)
	if err != nil {
		t.Fatalf("second prepare: %v", err)
	}
	if p2.Fingerprint != fp {
		t.Fatalf("second fingerprint = %q, want the stable source identity %q", p2.Fingerprint, fp)
	}
	if p2.Dependency != depV2 || p2.Dependency == p1.Dependency {
		t.Fatalf("second dependency = %q (first %q), want the new content-addressed %q",
			p2.Dependency, p1.Dependency, depV2)
	}
	if p2.Image == p1.Image {
		t.Fatalf("app image tag %q must rotate with the dependency reference, but the identity collided",
			p1.Image)
	}
	if len(*builds) != 4 {
		t.Fatalf("second preparation issued %d total builds, want 4 (a new dependency build and a new app build); builds: %q",
			len(*builds), buildTags(builds))
	}
	depBuild2, appBuild2 := (*builds)[2], (*builds)[3]
	if depBuild2.tag != depV2 {
		t.Fatalf("second dependency build tagged %q, want %q", depBuild2.tag, depV2)
	}
	if appBuild2.tag != p2.Image {
		t.Fatalf("second app build tagged %q, want the rotated image %q", appBuild2.tag, p2.Image)
	}
	if want := "FROM " + depV2 + "\n"; !strings.HasPrefix(appBuild2.dockerfile(t), want) {
		t.Fatalf("second app Dockerfile = %q, want FROM the new dependency %q", appBuild2.dockerfile(t), want)
	}
	if got := appBuild2.labels[labelDependency]; got != depV2 {
		t.Fatalf("second app build relay.dependency = %q, want %q", got, depV2)
	}
	// The scenario stays unpinned throughout: both dependency builds are FROM
	// the historical runtime base, never a pinned ref@digest.
	for which, b := range map[string]capturedBuild{"first": depBuild1, "second": depBuild2} {
		if want := "FROM python:3.14-slim\n"; !strings.HasPrefix(b.dockerfile(t), want) {
			t.Fatalf("%s dependency Dockerfile = %q, want the unpinned base FROM %q", which, b.dockerfile(t), want)
		}
	}
}

// buildTags renders the ordered tags of every captured build for a failure
// message.
func buildTags(builds *[]capturedBuild) []string {
	tags := make([]string, 0, len(*builds))
	for _, b := range *builds {
		tags = append(tags, b.tag)
	}
	return tags
}

// newReuseAwareCaptureScripts is newBuildCaptureScripts for reuse-sensitive
// prepare scenarios: it records every build AND reports each built tag present
// with the current relay.bootstrap label — exactly what a real daemon returns
// for a just-built image — so a later Prepare's reuse probe accepts an image
// whose tag still matches, while an image under a new tag still answers 404
// and falls through to a build.
func newReuseAwareCaptureScripts(t *testing.T, bootstrap string) (*client.Client, *[]capturedBuild) {
	t.Helper()
	builds := &[]capturedBuild{}
	builtTags := &builtTagSet{}
	cl := newScriptedDockerClient(t,
		dockerRoute{
			method: http.MethodGet, path: "/json",
			serve: builtImageInspectServe(builtTags, func() map[string]string {
				return map[string]string{labelBootstrap: bootstrap}
			}),
		},
		dockerRoute{
			method: http.MethodPost, path: "/build", body: `{"stream":"ok"}`,
			onRequest: func(r *http.Request) {
				*builds = append(*builds, capturedBuild{request: r})
				registerBuiltTag(builtTags, r)
			},
			onBody: func(b []byte) {
				last := &(*builds)[len(*builds)-1]
				last.tar = append([]byte(nil), b...)
				last.tag = last.request.URL.Query().Get("t")
				if labels := last.request.URL.Query().Get("labels"); labels != "" {
					if err := json.Unmarshal([]byte(labels), &last.labels); err != nil {
						t.Fatalf("decode build labels %q: %v", labels, err)
					}
				}
			},
		},
	)
	return cl, builds
}
