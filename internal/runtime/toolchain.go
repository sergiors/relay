package runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"strconv"
	"strings"
	"unicode"

	"relay/internal/runtime/plan"
)

// toolchainStagePrefix names the Dockerfile stage that materializes a plan's
// runtime tools. The suffix is the content address of the stage's inputs, so a
// changed base image, architecture, or tool definition produces a different
// stage name instead of silently reusing an incompatible cache.
const toolchainStagePrefix = "relay-toolchain-"

// toolchainStageName returns the content-addressed name of the stage that
// materializes p.RuntimeTools, or "" when the plan does not request tools. The
// name hashes the toolchain base reference, target architecture, and every
// resolved runtime tool (including the artifact variant selected for the
// architecture), so two plans share a stage only when they describe the exact
// same tool payload. It is also the reuse identity BuildKit sees through the
// identical stage instructions, which is why the same name must describe the
// same content.
func toolchainStageName(p plan.BuildPlan) (string, error) {
	if len(p.RuntimeTools) == 0 {
		return "", nil
	}
	return toolchainStageNameFor(toolchainBaseImage(p), p.TargetArch, p.RuntimeTools)
}

// toolchainBaseImage returns the base the toolchain stage is built FROM. A plan
// without an explicit toolchain base keeps the historical behavior of building
// it from the workload base.
func toolchainBaseImage(p plan.BuildPlan) string {
	if p.ToolchainBaseImage != "" {
		return p.ToolchainBaseImage
	}
	return p.BaseImage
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
	// procedure or mount layout) so existing app-image tags and BuildKit caches
	// cannot describe a stage produced by the old renderer.
	hashField(h, "relay-toolchain-stage-v2")
	hashField(h, baseImage)
	hashField(h, arch)
	hashField(h, plan.ToolchainDir)
	hashField(h, plan.ToolchainMountDir)
	hashField(h, strconv.Itoa(len(tools)))
	for _, tool := range tools {
		if err := hashRuntimeTool(h, tool, arch); err != nil {
			return "", err
		}
	}
	suffix := hex.EncodeToString(h.Sum(nil))[:tagPrefixLen]
	return toolchainStagePrefix + suffix, nil
}

// toolchainToolName returns the file name a tool takes inside the toolchain
// stage. The base name of the tool's destination is the only part of the
// destination that survives into the stage, so it must be a plain file name.
func toolchainToolName(tool plan.RuntimeTool) (string, error) {
	name := path.Base(tool.Destination)
	if name == "" || name == "." || name == ".." || name == "/" {
		return "", fmt.Errorf("runtime tool destination %q has no file name", tool.Destination)
	}
	if strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return "", fmt.Errorf(
			"runtime tool destination %q must not contain control characters",
			tool.Destination,
		)
	}
	return name, nil
}
