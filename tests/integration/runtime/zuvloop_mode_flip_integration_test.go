//go:build integration

// Zuvloop mode-flip integration coverage against a real Docker daemon: an
// enabled invoking app must resolve a mode-specific immutable image ref while a
// disabled worker keeps the raw source ref, both stay stable across re-prepare
// and a flip back, Prepared.Fingerprint stays the raw source identity, and a
// service-only app is never mode-scoped. The exact mode-tag derivation remains
// covered by the package-local unit tests.
package runtime_test

import (
	"context"
	"testing"
	"time"

	"github.com/moby/moby/client"

	"relay/internal/app"
	"relay/internal/testutil"
)

func modeFlipBootstrapLabel(
	t *testing.T, ctx context.Context, cli *client.Client, image string,
) string {
	t.Helper()
	insp, err := cli.ImageInspect(ctx, image)
	if err != nil {
		t.Fatalf("inspect image %s: %v", image, err)
	}
	if insp.Config == nil {
		t.Fatalf("image %s has no config (no labels)", image)
	}
	return insp.Config.Labels[labelBootstrap]
}

// TestIntegrationPythonZuvloopModeFlipRebuildsImage pins the cross-worker
// tag-collision rule end to end against a real daemon: a Python invocation
// image built with PYTHON_ZUVLOOP carries a distinct, mode-specific baked tag
// (never the raw source tag the disabled worker uses), so two workers with
// different settings resolve two IMMUTABLE refs for the same app instead of
// alternately retagging one mutable name. Each ref labels for its own mode, and
// every manager reuses its own ref. Prepared.Fingerprint stays the raw
// app-source identity in every mode, and a service-only app is never
// mode-scoped: one raw ref and label for both modes, so flipping the setting
// must not rebuild its image.
func TestIntegrationPythonZuvloopModeFlipRebuildsImage(t *testing.T) {
	cli := testutil.RequireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	fn := writeZuvloopApp(t)
	fp, err := app.FingerprintApp(fn.Dir, fn.Template)
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	rawRef := ImageRef(fn.Name, fp)

	mOff, _ := newManagerWithOptions(t)
	preparedOff, err := mOff.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare disabled: %v", err)
	}
	if preparedOff.Image != rawRef {
		t.Fatalf("disabled baked image ref = %s, want the unchanged raw source tag %s",
			preparedOff.Image, rawRef)
	}
	labelOff := modeFlipBootstrapLabel(t, ctx, cli, preparedOff.Image)

	mOn, _ := newManagerWithOptions(t, WithPythonZuvloop(true))
	// A separate enabled manager must select a different ref: the mode split is
	// observable without recomputing the private mode fingerprint.
	preparedOn, err := mOn.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare enabled: %v", err)
	}
	if preparedOn.Image == preparedOff.Image || preparedOn.Image == rawRef {
		t.Fatalf("an enabled invoking app must use a mode-specific tag; got %s (disabled %s, raw %s)",
			preparedOn.Image, preparedOff.Image, rawRef)
	}
	labelOn := modeFlipBootstrapLabel(t, ctx, cli, preparedOn.Image)
	if labelOn == labelOff {
		t.Fatalf("enabling PYTHON_ZUVLOOP must produce a different relay.bootstrap label (both %s)",
			labelOn)
	}

	// The mode tag labels for its own mode: a second enabled prepare reuses its
	// ref and label (no redundant rebuild).
	preparedOn2, err := mOn.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare enabled again: %v", err)
	}
	if preparedOn2.Image != preparedOn.Image {
		t.Errorf("second enabled prepare ref = %s, want the stable enabled ref %s",
			preparedOn2.Image, preparedOn.Image)
	}
	if got := modeFlipBootstrapLabel(t, ctx, cli, preparedOn2.Image); got != labelOn {
		t.Errorf("second enabled prepare label = %s, want the enabled label %s", got, labelOn)
	}

	// Flip back: the disabled worker probes its RAW ref and reuses the ORIGINAL
	// disabled image (same ref, same label), never the enabled mode's image.
	mOff2, _ := newManagerWithOptions(t)
	preparedOff2, err := mOff2.Prepare(ctx, fn)
	if err != nil {
		t.Fatalf("prepare flipped back: %v", err)
	}
	if preparedOff2.Image != rawRef || preparedOff2.Image != preparedOff.Image {
		t.Errorf("flipped-back image ref = %s, want the original disabled ref %s (raw %s)",
			preparedOff2.Image, preparedOff.Image, rawRef)
	}
	if got := modeFlipBootstrapLabel(t, ctx, cli, preparedOff2.Image); got != labelOff {
		t.Errorf("flipped-back label = %s, want the original disabled label %s",
			got, labelOff)
	}

	// Tag separations never leak into the persisted identity: every handle
	// carries the raw source fingerprint, never a mode-scoped digest.
	for name, prepared := range map[string]*Prepared{
		"off": preparedOff, "on": preparedOn,
		"on2": preparedOn2, "off2": preparedOff2,
	} {
		if prepared.Fingerprint != fp {
			t.Errorf("%s Prepared.Fingerprint = %s, want the raw source fingerprint %s",
				name, prepared.Fingerprint, fp)
		}
	}

	// Service-only app: never mode-scoped — identical raw ref + label under
	// both modes, so flipping the setting must NOT rebuild its image.
	svcTemplate := &app.Template{
		Runtime: "python3.14",
		Services: []app.Service{{
			Name: "web", Entrypoint: "service.py", Port: 3000, Replicas: 1,
		}},
	}
	svcDir := fn.Dir
	writeFile(t, svcDir, "svc-handlers.py", "def noop(event, context):\n    pass\n")
	writeFile(t, svcDir, "service.py", "def main():\n    pass\n")
	svcFn := app.App{Name: "py-zuvloop-svc", Dir: svcDir, Template: svcTemplate}
	svcFp, err := app.FingerprintApp(svcFn.Dir, svcFn.Template)
	if err != nil {
		t.Fatalf("service-only fingerprint: %v", err)
	}
	svcRawRef := ImageRef(svcFn.Name, svcFp)

	svcOff, err := mOff.Prepare(ctx, svcFn)
	if err != nil {
		t.Fatalf("prepare service-only (disabled): %v", err)
	}
	if svcOff.Image != svcRawRef {
		t.Errorf("service-only disabled image ref = %s, want the raw source tag %s",
			svcOff.Image, svcRawRef)
	}
	labelSvcOff := modeFlipBootstrapLabel(t, ctx, cli, svcOff.Image)

	svcOn, err := mOn.Prepare(ctx, svcFn)
	if err != nil {
		t.Fatalf("prepare service-only (enabled): %v", err)
	}
	if svcOn.Image != svcRawRef || svcOn.Image != svcOff.Image {
		t.Errorf("service-only app image ref changed with the mode: %s vs %s (want the raw source tag %s)",
			svcOff.Image, svcOn.Image, svcRawRef)
	}
	labelSvcOn := modeFlipBootstrapLabel(t, ctx, cli, svcOn.Image)
	if labelSvcOn != labelSvcOff {
		t.Errorf("service-only app image label changed with the mode: %s vs %s (want identical)",
			labelSvcOff, labelSvcOn)
	}
	if svcOn.Fingerprint != svcFp || svcOff.Fingerprint != svcFp {
		t.Errorf("service-only Prepared.Fingerprint must stay %s; got off=%s on=%s",
			svcFp, svcOff.Fingerprint, svcOn.Fingerprint)
	}
}
