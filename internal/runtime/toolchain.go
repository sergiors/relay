package runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"

	"relay/internal/runtime/plan"
)

// toolchainStagePrefix names the Dockerfile stage that materializes a plan's
// runtime tools. The suffix is the content address of the stage's inputs, so a
// changed base image, architecture, or tool definition produces a different
// stage name instead of silently reusing an incompatible cache.
const toolchainStagePrefix = "relay-toolchain-"

// toolchainStageName returns the content-addressed name of the stage that
// materializes p.RuntimeTools, or "" when the plan does not request a toolchain
// stage. The name hashes the effective base reference, target architecture,
// and every resolved runtime tool (including the artifact variant selected for
// the architecture), so two plans share a stage only when they describe the
// exact same tool payload. It is also the reuse identity BuildKit sees through
// the identical stage instructions, which is why the same name must describe
// the same content.
func toolchainStageName(p plan.BuildPlan) (string, error) {
	if !p.ToolchainStage {
		return "", nil
	}
	return toolchainStageNameFor(p.BaseImage, p.TargetArch, p.RuntimeTools)
}

// toolchainStageNameFor is toolchainStageName with explicit inputs. The
// bootstrap label hashes the name with the caller-provided build architecture,
// while the renderer uses the plan's stamped TargetArch; keeping one
// implementation makes both observe the same content address.
func toolchainStageNameFor(
	baseImage, arch string,
	tools []plan.RuntimeTool,
) (string, error) {
	if len(tools) == 0 {
		return "", fmt.Errorf("toolchain stage requires at least one runtime tool")
	}
	if baseImage == "" {
		return "", fmt.Errorf("toolchain stage requires a base image")
	}
	if arch == "" {
		return "", fmt.Errorf("toolchain stage requires a target architecture")
	}

	h := sha256.New()
	// The scheme marker is part of the content address: change it whenever the
	// rendered stage's semantics change (e.g. a different extraction/install
	// procedure) so existing app-image tags and BuildKit caches cannot describe
	// a stage produced by the old renderer.
	hashField(h, "relay-toolchain-stage-v1")
	hashField(h, baseImage)
	hashField(h, arch)
	hashField(h, strconv.Itoa(len(tools)))
	for _, tool := range tools {
		if err := hashRuntimeTool(h, tool, arch); err != nil {
			return "", err
		}
	}
	suffix := hex.EncodeToString(h.Sum(nil))[:tagPrefixLen]
	return toolchainStagePrefix + suffix, nil
}
