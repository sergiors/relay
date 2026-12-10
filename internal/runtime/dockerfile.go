package runtime

import (
	"fmt"
	"path"
	"strconv"
	"strings"
	"unicode"

	"relay/internal/runtime/plan"
)

// renderDockerfile is the only Dockerfile renderer, shared by every engine; an
// engine expresses its needs as plan data rather than generating a Dockerfile.
// The app source is copied into WorkDir (the historical baked-source image).
// A plan with runtime tools emits them in a leading content-addressed stage and
// mounts that stage read-only for the RUN steps that need a tool, so the tools
// are never copied into the workload image.
func renderDockerfile(p plan.BuildPlan) (string, error) {
	return renderDockerfileWithSource(p, true)
}

// renderDockerfileWithSource makes the source COPY optional. copySource is false
// for a HOT_RELOAD image: the live source is bind-mounted at runtime instead of
// copied, while the generated plan files and the install/user/entrypoint steps
// are emitted exactly as before. The build context still holds the same
// immutable snapshot the fingerprint was derived from, so the tag and the
// mounted tree cannot describe different bytes.
//
// A baked image emits the source-independent work first (runtime tools, user
// setup, BeforeSource files, and BeforeSourceInstall commands), then the app
// source, then the source-dependent files and Install commands. Only a
// source-only edit invalidates the source and later layers; the earlier layers
// stay cached. A source-mounted image has no source COPY, so it keeps the
// historical file/tool/install/user order byte-for-byte.
func renderDockerfileWithSource(p plan.BuildPlan, copySource bool) (string, error) {
	// Validate the generated file list once and use the SAME relative paths the
	// stager writes, so a rendered COPY can never name a path the stager would
	// reject or resolve differently.
	planFileRels, err := validatePlanFiles(p.Files)
	if err != nil {
		return "", err
	}
	copyOwnerFlag, err := copyOwnerFlag(p.CopyOwner)
	if err != nil {
		return "", err
	}

	var b strings.Builder

	// A plan with runtime tools emits a leading, content-addressed stage that
	// holds only those tools. Install RUNs mount that stage read-only for the
	// duration of the command, so the workload image never carries uv/pnpm and
	// the stage's cache is shared by every plan with the same toolchain base,
	// architecture, and tools.
	toolchainStage, err := toolchainStageName(p)
	if err != nil {
		return "", err
	}
	if toolchainStage != "" {
		fmt.Fprintf(&b, "FROM %s AS %s\n", toolchainBaseImage(p), toolchainStage)
		if err := renderToolchainStage(&b, p); err != nil {
			return "", err
		}
	}

	fmt.Fprintf(&b, "FROM %s\n", p.BaseImage)
	if p.WorkDir != "" {
		fmt.Fprintf(&b, "WORKDIR %s\n", p.WorkDir)
	}

	// Each file's absolute Path is mirrored into the context at its validated
	// relative path, so COPY names that same relative path and writes it into
	// the file's parent directory in the image.
	renderPlanFileCopies := func(include func(plan.File) bool) {
		for i, f := range p.Files {
			if !include(f) {
				continue
			}
			fmt.Fprintf(&b, "COPY%s %s %s/\n", copyOwnerFlag, planFileRels[i], path.Dir(f.Path))
		}
	}
	toolMountFlag := ""
	if toolchainStage != "" {
		toolMountFlag, err = renderToolchainMountFlag(toolchainStage)
		if err != nil {
			return "", err
		}
	}
	renderCommands := func(commands []string, mounts []plan.CacheMount) error {
		cacheFlags, err := renderCommandCacheMounts(p, mounts)
		if err != nil {
			return err
		}
		for _, cmd := range commands {
			if cmd == "" {
				continue
			}
			flags := cacheFlags
			rendered := cmd
			if toolMountFlag != "" && p.UsesRuntimeTools(cmd) {
				flags += toolMountFlag
				rendered = renderToolchainCommand(cmd)
			}
			fmt.Fprintf(&b, "RUN%s %s\n", flags, rendered)
		}
		return nil
	}

	if copySource {
		// A BeforeSource COPY runs before the whole-tree source COPY, so a
		// destination the source COPY writes would be overwritten by the app
		// source. Reject that plan instead of silently baking the wrong bytes.
		if err := validateBeforeSourceDestinations(p); err != nil {
			return "", err
		}
		// Source-independent work runs first so a source-only edit leaves these
		// layers cached. UserSetup only provisions the runtime identity and
		// must not read copied app content (see plan.BuildPlan.UserSetup).
		if p.UserSetup != "" {
			fmt.Fprintf(&b, "RUN %s\n", p.UserSetup)
		}
		renderPlanFileCopies(func(f plan.File) bool { return f.BeforeSource })
		if err := renderCommands(p.BeforeSourceInstall, p.InstallCacheMounts); err != nil {
			return "", err
		}

		dest := p.WorkDir
		if dest == "" {
			dest = "/"
		}
		fmt.Fprintf(&b, "COPY%s . %s\n", copyOwnerFlag, dest)

		renderPlanFileCopies(func(f plan.File) bool { return !f.BeforeSource })
		if err := renderCommands(p.Install, p.InstallCacheMounts); err != nil {
			return "", err
		}
	} else {
		// Historical order for a source-mounted image, which has nothing to
		// separate. Phase markers do not reorder its files or commands, so its
		// rendered identity is unchanged.
		renderPlanFileCopies(func(plan.File) bool { return true })
		if err := renderCommands(p.BeforeSourceInstall, p.InstallCacheMounts); err != nil {
			return "", err
		}
		if err := renderCommands(p.Install, p.InstallCacheMounts); err != nil {
			return "", err
		}
		if p.UserSetup != "" {
			fmt.Fprintf(&b, "RUN %s\n", p.UserSetup)
		}
	}

	if p.User != "" {
		fmt.Fprintf(&b, "USER %s\n", p.User)
	}
	if len(p.Entrypoint) > 0 {
		fmt.Fprintf(&b, "ENTRYPOINT %s\n", quoteEntrypointJSON(p.Entrypoint))
	}
	return b.String(), nil
}

// renderCommandCacheMounts renders the deterministic RUN --mount flags shared by
// every command in one install list. Each mount's id base gains the plan's
// app-scoped cache namespace and its target architecture, so the same runtime and
// package manager never share a cache across apps or architectures. The mounts
// are performance-only: the flags are emitted on install command runs and nowhere
// else, and they never participate in image identity or dependency fingerprints.
func renderCommandCacheMounts(p plan.BuildPlan, mounts []plan.CacheMount) (string, error) {
	if len(mounts) == 0 {
		return "", nil
	}
	if p.CacheNamespace == "" {
		return "", fmt.Errorf("cache mounts require a cache namespace")
	}
	if p.TargetArch == "" {
		return "", fmt.Errorf("cache mounts require a target architecture")
	}
	seen := make(map[string]struct{}, len(mounts))
	var b strings.Builder
	for i, mount := range mounts {
		if err := mount.Validate(); err != nil {
			return "", fmt.Errorf("cache mount %d: %w", i, err)
		}
		if _, ok := seen[mount.Target]; ok {
			return "", fmt.Errorf("cache mount %d: duplicate target %q", i, mount.Target)
		}
		seen[mount.Target] = struct{}{}
		id := mount.ID
		if p.CacheNamespace != "" {
			id += "-" + p.CacheNamespace
		}
		id += "-" + p.TargetArch
		if err := plan.ValidateCacheMountID(id); err != nil {
			return "", fmt.Errorf("cache mount %d: %w", i, err)
		}
		fmt.Fprintf(&b, " --mount=type=cache,id=%s,target=%s,sharing=%s",
			id, mount.Target, mount.Sharing)
	}
	return b.String(), nil
}

// validateBeforeSourceDestinations rejects a BeforeSource plan file that the
// baked app source COPY would overwrite: its COPY runs first, so a destination
// at or under the source COPY destination would be replaced by the app source
// and the later build step would not read the generated bytes. The comparison
// is POSIX and path-component aware, so "/app2" is a sibling of "/app", not a
// child. A source-mounted plan has no source COPY and keeps every file in plan
// order, so it never needs this check.
func validateBeforeSourceDestinations(p plan.BuildPlan) error {
	sourceRoot := p.WorkDir
	if sourceRoot == "" {
		sourceRoot = "/"
	}
	sourceRoot = path.Clean(sourceRoot)
	for _, f := range p.Files {
		if !f.BeforeSource {
			continue
		}
		if sourceRoot == "/" || f.Path == sourceRoot || strings.HasPrefix(f.Path, sourceRoot+"/") {
			return fmt.Errorf(
				"plan file %q: BeforeSource destination is overwritten by the source COPY into %q",
				f.Path, sourceRoot,
			)
		}
	}
	return nil
}

// copyOwnerFlag renders the COPY --chown flag for p.CopyOwner, or "" when no
// ownership conversion is requested. The owner is restricted to a numeric
// user[:group] because a Dockerfile flag is a single unquoted token: an
// arbitrary string could terminate the COPY line, switch to another
// instruction, or name a user that does not exist in the image.
func copyOwnerFlag(owner string) (string, error) {
	if owner == "" {
		return "", nil
	}
	user, group, hasGroup := strings.Cut(owner, ":")
	if !numericID(user) || (hasGroup && !numericID(group)) {
		return "", fmt.Errorf("copy owner %q must be a numeric user[:group]", owner)
	}
	return " --chown=" + owner, nil
}

// numericID reports whether s is a non-empty unsigned decimal integer.
func numericID(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// validateRuntimeToolDestination requires the absolute, control-free path the
// renderer writes into a COPY or RUN. Plan data is registry-declared; the check
// is defense-in-depth so a future tool cannot terminate the instruction or
// install outside the image.
func validateRuntimeToolDestination(destination string) error {
	if destination == "" || !strings.HasPrefix(destination, "/") {
		return fmt.Errorf("runtime tool destination %q must be an absolute path", destination)
	}
	if strings.IndexFunc(destination, unicode.IsControl) >= 0 {
		return fmt.Errorf(
			"runtime tool destination %q must not contain control characters",
			destination,
		)
	}
	return nil
}

// renderToolchainMountFlag mounts the toolchain stage's tool directory
// read-only for the RUN step. The stage holds only tools, so the mount cannot
// shadow application files or dependency payloads. Both paths are constants;
// validating them keeps a future change from breaking the comma-separated
// BuildKit mount flag.
func renderToolchainMountFlag(stage string) (string, error) {
	for _, mountPath := range []string{plan.ToolchainDir, plan.ToolchainMountDir} {
		if err := validateToolchainMountPath(mountPath); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf(
		" --mount=type=bind,from=%s,source=%s,target=%s,readonly",
		stage, plan.ToolchainDir, plan.ToolchainMountDir,
	), nil
}

// validateToolchainMountPath requires a clean absolute path whose bytes cannot
// split the Dockerfile RUN or the comma-separated mount options.
func validateToolchainMountPath(mountPath string) error {
	if mountPath == "" || !path.IsAbs(mountPath) || path.Clean(mountPath) != mountPath {
		return fmt.Errorf("toolchain mount path %q must be an absolute clean path", mountPath)
	}
	if mountPath == "/" {
		return fmt.Errorf("toolchain mount path %q must not be the container root", mountPath)
	}
	if strings.IndexFunc(mountPath, unicode.IsControl) >= 0 {
		return fmt.Errorf("toolchain mount path %q must not contain control characters", mountPath)
	}
	if strings.ContainsAny(mountPath, " \t,\"'`\\") {
		return fmt.Errorf("toolchain mount path %q contains unsafe characters", mountPath)
	}
	return nil
}

// renderToolchainCommand prepends the mounted tool directory to PATH for the
// whole command. The single-quoted inner shell preserves the original command
// byte-for-byte while letting every command in a chain resolve uv/pnpm.
func renderToolchainCommand(cmd string) string {
	return "PATH=" + plan.ToolchainMountDir + ":$PATH sh -c " + dockerfileShellArg(cmd)
}

// renderToolchainStage writes the tool materialization of the build-only stage.
// Each tool is placed under ToolchainDir using its destination's base name; the
// stage carries nothing else, so a RUN that mounts it sees only tools. An
// image-copy tool becomes a COPY --from; an artifact tool becomes one
// fail-closed RUN. An artifact with no variant for the target architecture
// fails the render, so an unsupported target is a build-time error, never a
// silently missing tool.
func renderToolchainStage(b *strings.Builder, p plan.BuildPlan) error {
	seen := make(map[string]struct{}, len(p.RuntimeTools))
	for i, tool := range p.RuntimeTools {
		if err := tool.ValidateForm(); err != nil {
			return fmt.Errorf("runtime tool %d: %w", i, err)
		}
		if err := validateRuntimeToolDestination(tool.Destination); err != nil {
			return fmt.Errorf("runtime tool %d: %w", i, err)
		}
		name, err := toolchainToolName(tool)
		if err != nil {
			return fmt.Errorf("runtime tool %d: %w", i, err)
		}
		if _, ok := seen[name]; ok {
			return fmt.Errorf("runtime tool %d: duplicate toolchain name %q", i, name)
		}
		seen[name] = struct{}{}
		destination := path.Join(plan.ToolchainDir, name)

		if tool.Artifact == nil {
			// Image-copy form: pull the pinned binary out of another image.
			if tool.From == "" || tool.Source == "" {
				return fmt.Errorf(
					"runtime tool %d: incomplete image copy (from=%q source=%q destination=%q)",
					i, tool.From, tool.Source, tool.Destination,
				)
			}
			fmt.Fprintf(b, "COPY --from=%s %s %s\n", tool.From, tool.Source, destination)
			continue
		}
		if p.TargetArch == "" {
			return fmt.Errorf(
				"runtime tool %q: artifact requires a target architecture",
				tool.Destination,
			)
		}
		variant, ok := tool.Artifact.VariantForArch(p.TargetArch)
		if !ok {
			return fmt.Errorf(
				"runtime tool %q: no artifact variant for architecture %q",
				tool.Destination, p.TargetArch,
			)
		}
		if err := validateArtifactVariant(variant); err != nil {
			return fmt.Errorf("runtime tool %q: %w", tool.Destination, err)
		}
		b.WriteString(renderArtifactTool(i, destination, variant))
	}
	return nil
}

// renderArtifactTool renders one fail-closed RUN that retrieves and verifies
// the pinned archive, extracts exactly the validated member, installs it at
// destination, and removes scratch paths before the layer commits. A
// checksum-keyed BuildKit cache mount shares verified archives across builds;
// sharing=locked serializes access to the deterministic temporary download
// name.
func renderArtifactTool(
	i int,
	destination string,
	variant plan.ArtifactVariant,
) string {
	archive := fmt.Sprintf("/tmp/relay-tool-%d.tar.gz", i)
	unpack := fmt.Sprintf("/tmp/relay-tool-%d.unpack", i)
	sources := make([]plan.ArtifactSource, 0, 1+len(variant.Fallbacks))
	sources = append(sources, plan.ArtifactSource{
		URL: variant.URL, SHA256: variant.SHA256, Member: variant.Member,
	})
	sources = append(sources, variant.Fallbacks...)

	var b strings.Builder
	fmt.Fprintf(&b,
		"RUN --mount=type=cache,id=relay-artifact-%s,"+
			"target=/var/cache/relay-artifacts,sharing=locked "+
			"<<'RELAY_ARTIFACT'\n",
		variant.SHA256)
	b.WriteString("set -eu\n\n")
	b.WriteString("artifact_cache=/var/cache/relay-artifacts\n")
	fmt.Fprintf(&b, "artifact_archive=%s\n", dockerfileShellArg(archive))
	fmt.Fprintf(&b, "artifact_unpack=%s\n", dockerfileShellArg(unpack))
	fmt.Fprintf(&b, "destination=%s\n", dockerfileShellArg(destination))
	fmt.Fprintf(&b, "destination_dir=%s\n",
		dockerfileShellArg(path.Dir(destination)))
	b.WriteString("artifact_sha256=\nartifact_member=\n")
	b.WriteString(artifactToolShellHelpers)

	// Inspect every source's cache before any network access. The primary wins
	// when multiple caches are valid, while a verified fallback cache bypasses a
	// temporarily unavailable primary on future builds.
	for _, source := range sources {
		fmt.Fprintf(&b, "use_cached_archive %s %s\n",
			dockerfileShellArg(source.SHA256),
			dockerfileShellArg(source.Member))
	}
	b.WriteString("\n")

	// Try sources in plan order, three bounded attempts each. A checksum
	// mismatch is fatal immediately; only a failed download advances to the
	// next source.
	for _, source := range sources {
		fmt.Fprintf(&b, "try_download_archive %s %s %s\n",
			dockerfileShellArg(source.URL),
			dockerfileShellArg(source.SHA256),
			dockerfileShellArg(source.Member))
	}
	failure := "artifact download failed after 3 attempts"
	if len(sources) > 1 {
		failure = "artifact download failed for all sources after 3 attempts each"
	}
	fmt.Fprintf(&b, "\nrequire_archive %s\n", dockerfileShellArg(failure))
	b.WriteString(artifactToolShellFinish)
	b.WriteString("RELAY_ARTIFACT\n")
	return b.String()
}

// artifactToolShellHelpers is the static shell shared by every artifact RUN. Go
// renders each source as an argument list, so these functions contain no
// artifact values and the caller keeps the primary-then-fallback order
// explicit.
const artifactToolShellHelpers = `
# use_cached_archive DIGEST MEMBER reuses only a cache entry whose digest
# still verifies. Sources are inspected in plan order before any network
# access, so the primary wins when multiple caches are valid and a verified
# fallback remains usable while the primary is unavailable.
use_cached_archive() {
  digest=$1
  member=$2
  cached=$artifact_cache/$digest.tar.gz
  if [ ! -f "$cached" ]; then
    return 0
  fi
  if ! echo "$digest  $cached" | sha256sum -c - >/dev/null 2>&1; then
    rm -f "$cached"
    return 0
  fi
  if [ -f "$artifact_archive" ]; then
    return 0
  fi
  cp "$cached" "$artifact_archive"
  artifact_sha256=$digest
  artifact_member=$member
}

# try_download_archive URL DIGEST MEMBER makes three bounded attempts
# against one source. A checksum mismatch is fatal at once; a failed download
# only advances the retry loop and then the caller's next source.
try_download_archive() {
  url=$1
  digest=$2
  member=$3
  cached=$artifact_cache/$digest.tar.gz
  temp=$artifact_cache/.$digest.download
  if [ -f "$artifact_archive" ]; then
    return 0
  fi
  attempt=1
  while [ "$attempt" -le 3 ]; do
    rm -f "$temp"
    if busybox timeout -k 2 25 busybox wget -T 20 -O "$temp" "$url"; then
      if ! echo "$digest  $temp" | sha256sum -c -; then
        rm -f "$temp" "$cached" "$artifact_archive" "$artifact_unpack"
        echo 'artifact SHA-256 mismatch' >&2
        exit 1
      fi
      mv "$temp" "$cached"
      cp "$cached" "$artifact_archive"
      artifact_sha256=$digest
      artifact_member=$member
      return 0
    fi
    rm -f "$temp"
    if [ "$attempt" -lt 3 ]; then
      sleep "$attempt"
    fi
    attempt=$((attempt + 1))
  done
  return 0
}

# require_archive MESSAGE fails closed unless a verified archive was selected
# from the cache or downloaded from one of the sources.
require_archive() {
  if [ ! -f "$artifact_archive" ]; then
    echo "$1" >&2
    exit 1
  fi
}
`

// artifactToolShellFinish verifies the selected archive again, extracts
// exactly the validated member, installs it with executable permissions, and
// removes the scratch paths before the layer commits.
const artifactToolShellFinish = `
echo "$artifact_sha256  $artifact_archive" | sha256sum -c -
rm -rf "$artifact_unpack"
mkdir -p "$artifact_unpack"
tar -xzf "$artifact_archive" -C "$artifact_unpack" "$artifact_member"
mkdir -p "$destination_dir"
mv "$artifact_unpack/$artifact_member" "$destination"
chmod 0755 "$destination"
rm -rf "$artifact_unpack" "$artifact_archive"
`

// validateArtifactVariant rejects a variant whose data could produce an unsafe
// or non-deterministic Dockerfile: a non-HTTPS URL, shell-hostile URL bytes
// (quotes, backslash, whitespace) or any Unicode control character, a malformed
// digest, or a member that is not a clean relative path. The plan data is
// trusted (registry constants); this is defense-in-depth against a future tool
// definition and makes path traversal impossible.
func validateArtifactVariant(v plan.ArtifactVariant) error {
	if v.Arch == "" {
		return fmt.Errorf("artifact variant has no architecture")
	}
	if !strings.HasPrefix(v.URL, "https://") {
		return fmt.Errorf("artifact variant for %s: url %q must be https", v.Arch, v.URL)
	}
	if strings.ContainsAny(v.URL, " \t\r\n\"'`\\") {
		return fmt.Errorf(
			"artifact variant for %s: url %q contains unsafe characters", v.Arch, v.URL,
		)
	}
	// Raw control bytes (notably NUL and ESC) would otherwise reach the
	// rendered heredoc verbatim; member and destination use the same rule.
	if strings.IndexFunc(v.URL, unicode.IsControl) >= 0 {
		return fmt.Errorf(
			"artifact variant for %s: url %q must not contain control characters", v.Arch, v.URL,
		)
	}
	if len(v.SHA256) != 64 {
		return fmt.Errorf(
			"artifact variant for %s: sha256 %q must be 64 hex characters", v.Arch, v.SHA256,
		)
	}
	for _, c := range v.SHA256 {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return fmt.Errorf(
				"artifact variant for %s: sha256 %q must be lowercase hex", v.Arch, v.SHA256,
			)
		}
	}
	if err := validateArtifactMember(v.Member); err != nil {
		return err
	}
	for i, fallback := range v.Fallbacks {
		if err := validateArtifactSource(v.Arch, fallback); err != nil {
			return fmt.Errorf("fallback %d: %w", i, err)
		}
	}
	return nil
}

func validateArtifactSource(arch string, source plan.ArtifactSource) error {
	return validateArtifactVariant(plan.ArtifactVariant{
		Arch: arch, URL: source.URL, SHA256: source.SHA256, Member: source.Member,
	})
}

// validateArtifactMember rejects a tar member that is not a clean, non-option
// relative path: an empty member, an absolute path, a leading "-", a backslash,
// or any "."/".." segment could escape the extraction directory or be mistaken
// for a tar flag.
func validateArtifactMember(member string) error {
	if member == "" {
		return fmt.Errorf("artifact member is empty")
	}
	if strings.IndexFunc(member, unicode.IsControl) >= 0 {
		return fmt.Errorf("artifact member %q must not contain control characters", member)
	}
	if strings.HasPrefix(member, "/") || strings.HasPrefix(member, "-") {
		return fmt.Errorf("artifact member %q must be a relative path without a leading %q", member, string(member[0]))
	}
	if strings.Contains(member, "\\") {
		return fmt.Errorf("artifact member %q must not contain a backslash", member)
	}
	if path.Clean(member) != member {
		return fmt.Errorf("artifact member %q must be a clean relative path", member)
	}
	for seg := range strings.SplitSeq(member, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("artifact member %q must not contain an empty, \".\", or \"..\" segment", member)
		}
	}
	return nil
}

// dockerfileShellArg renders s as exactly one POSIX shell word for a Dockerfile
// RUN. Conservative shell-safe bytes are emitted bare so ordinary paths and
// digests stay readable; anything else is single-quoted. Plan data is validated
// before it reaches here; the quoting is defense-in-depth so a future value
// cannot split or expand inside the RUN.
func dockerfileShellArg(s string) string {
	if s == "" {
		return "''"
	}
	if dockerfileShellSafe(s) {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// dockerfileShellSafe reports whether every byte of s needs no quoting. It is
// deliberately conservative: a byte outside the set always triggers quoting.
func dockerfileShellSafe(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '_', c == '@', c == '%', c == '+', c == '=', c == ':', c == ',', c == '.', c == '/', c == '-':
		default:
			return false
		}
	}
	return true
}

// quoteEntrypointJSON renders an ENTRYPOINT as a JSON array so arguments with
// special characters are preserved.
func quoteEntrypointJSON(args []string) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, a := range args {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(strconv.Quote(a))
	}
	b.WriteByte(']')
	return b.String()
}
