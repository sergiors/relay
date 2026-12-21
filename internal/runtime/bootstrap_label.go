package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"relay/internal/runtime/plan"
)

// bootstrapHash returns a short (16 hex char) sha256 over the plan's
// runtime-injected files (the embedded bootstrap and anything else the engine
// injects, e.g. a package.json), the execution protocol version, the runtime's
// external tools (the pinned uv binary or the pinned pnpm artifact), the
// source-independent and source-dependent build-time Install commands (e.g. the
// managed OTel installs or the pinned esbuild TypeScript transpilation), the
// COPY --chown ownership, the user-setup command, the runtime user, AND the
// entrypoint. It is the content the relay.bootstrap image label pins: an image
// whose label differs was built with a different (stale) bootstrap, protocol,
// tool version, compile step, or ownership model and must be rebuilt even though
// its tag is content-current for the app source.
//
// Each runtime tool is hashed by its RESOLVED identity for the plan's target
// architecture (the artifact variant selected by arch), so the pinned download
// URL, checksum, member, and destination are all part of the image identity and
// a tool bump re-fingerprints the image. An artifact tool with no variant for
// arch is an error, never a hash of an unresolved tool.
func bootstrapHash(p plan.BuildPlan, arch string) (string, error) {
	h := sha256.New()
	// The execution protocol is owned by Relay, not the embedded bootstrap
	// bytes. Hashing it here makes a protocol bump invalidate every prebuilt
	// image, so an image whose bootstrap speaks an older wire version is never
	// reused under an unchanged app tag.
	hashField(h, fmt.Sprintf("execution-protocol-v%d", executionProtocolVersion))
	for _, f := range p.Files {
		_, _ = h.Write([]byte(f.Path))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write(f.Content)
		_, _ = h.Write([]byte{0})
	}

	if len(p.RuntimeTools) > 0 {
		// The caller's build architecture and the plan's stamped target
		// architecture must describe the same stage. A mismatch would let the
		// label hash one content address while the renderer builds another.
		if p.TargetArch != "" && p.TargetArch != arch {
			return "", fmt.Errorf(
				"toolchain stage target architecture %q does not match build architecture %q",
				p.TargetArch, arch,
			)
		}
		// The stage name is the content address of the resolved tools (and the
		// base/architecture they were materialized on), so hashing it covers
		// the tool identity, a base change, and the build-only mount layout.
		stage, err := toolchainStageNameFor(toolchainBaseImage(p), arch, p.RuntimeTools)
		if err != nil {
			return "", err
		}
		hashField(h, stage)
	}

	for _, cmd := range p.BeforeSourceInstall {
		hashField(h, cmd)
	}

	for _, cmd := range p.Install {
		hashField(h, cmd)
	}
	// Ownership conversion and the user-setup/user switch are image content:
	// they decide the ownership and runtime identity of the copied files even
	// when the app source and bootstrap bytes are unchanged. Hashing them makes
	// an image built before an ownership-model change report a stale bootstrap
	// label, so it is rebuilt rather than reused under the same source tag.
	hashField(h, p.CopyOwner)
	hashField(h, p.UserSetup)
	hashField(h, p.User)
	for _, e := range p.Entrypoint {
		_, _ = h.Write([]byte(e))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:16], nil
}

// bootstrapLabelMatches reports whether the image with the given reference
// carries a relay.bootstrap label equal to want — i.e. it was built with the
// CURRENT bootstrap content. It is conservative in the same direction as
// imageExists: any inspect failure (daemon hiccup, label missing because the
// image predates the label) reports a mismatch so the caller rebuilds rather
// than reusing a possibly-stale image.
func (m *Manager) bootstrapLabelMatches(ctx context.Context, image, want string) bool {
	if want == "" {
		// No bootstrap content to pin (defensive; engines always inject one).
		return true
	}
	insp, err := m.cli.ImageInspect(ctx, image)
	if err != nil {
		m.log.Debug("App: image inspect failed; rebuilding",
			"image", image, "error", err)
		return false
	}
	var labels map[string]string
	if insp.Config != nil {
		labels = insp.Config.Labels
	}
	if labels == nil || labels[labelBootstrap] != want {
		m.log.Debug("App: image has stale bootstrap; rebuilding",
			"image", image)
		return false
	}
	return true
}
