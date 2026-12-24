//go:build benchmark

package benchmarks

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	stdruntime "runtime"
	"sort"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	runtimeBaselineSchemaVersion = 1
	runtimeBaselineName          = "relay-event-handler-execution"
	runtimeBenchmarkOutputEnv    = "BENCHMARK_OUTPUT_DIR"
	runtimeArtifactsRelDir       = "benchmarks/artifacts/runtime"
	runtimeResultsFileName       = "results.json"
	runtimeSummaryFileName       = "summary.md"
	runtimeSourceFingerprintMode = "sha256(deterministic source tree walk: relative path, file mode, and file contents or symlink target; excludes .git metadata, benchmarks/artifacts, and the configured output base and all descendants; no Git history or repository metadata required)"
)

type runtimeBenchmarkOutput struct {
	runID       string
	base        string
	dir         string
	resultsPath string
	summaryPath string
	defaultBase bool
}

type runtimePlatformMetadata struct {
	OS        string `json:"os"`
	Kernel    string `json:"kernel"`
	Arch      string `json:"arch"`
	GoVersion string `json:"goVersion"`
}

type runtimeBaselineSource struct {
	Head                string `json:"head"`
	WorktreeFingerprint string `json:"worktreeFingerprint"`
	Dirty               bool   `json:"dirty"`
	FingerprintMethod   string `json:"fingerprintMethod"`
}

type runtimeBaselineHandler struct {
	Name string `json:"name"`
	Work string `json:"work"`
}

type runtimeBaselineApp struct {
	Label    string                   `json:"label"`
	Handlers []runtimeBaselineHandler `json:"handlers"`
}

type runtimeBaselineIsolatedLatency struct {
	Samples   int       `json:"samples"`
	MedianMs  float64   `json:"medianMs"`
	P95Ms     float64   `json:"p95Ms"`
	MaxMs     float64   `json:"maxMs"`
	SamplesMs []float64 `json:"samplesMs"`
}

type runtimeBaselineMeasure struct {
	Run                    int      `json:"run,omitempty"`
	PublishSeconds         float64  `json:"publishSeconds"`
	ExecSeconds            float64  `json:"execSeconds"`
	SettleSeconds          float64  `json:"settleSeconds"`
	TotalSeconds           float64  `json:"totalSeconds"`
	PublishEventsPerSecond float64  `json:"publishEventsPerSecond"`
	InvocationsPerSecond   float64  `json:"invocationsPerSecond"`
	SettledEventsPerSecond float64  `json:"settledEventsPerSecond"`
	CompletedEvents        int      `json:"completedEvents"`
	CompletedInvocations   int      `json:"completedInvocations"`
	EventLatencyP50Ms      float64  `json:"eventLatencyP50Ms"`
	EventLatencyP95Ms      float64  `json:"eventLatencyP95Ms"`
	EventLatencyP99Ms      float64  `json:"eventLatencyP99Ms"`
	HandlerWorkP50Ms       float64  `json:"handlerWorkP50Ms"`
	HandlerWorkP95Ms       float64  `json:"handlerWorkP95Ms"`
	RelayHandlerMeanMs     float64  `json:"relayHandlerMeanMs"`
	RelayCPUSeconds        *float64 `json:"relayCpuSeconds"`
	RelayRSSPeakBytes      *int64   `json:"relayRssPeakBytes"`
	BrokerCPUSeconds       *float64 `json:"brokerCpuSeconds"`
	BrokerCPUMaxPercent    *float64 `json:"brokerCpuMaxPercent"`
	BrokerMemoryPeakBytes  *int64   `json:"brokerMemoryPeakBytes"`
	AppCPUSeconds          *float64 `json:"appCpuSeconds"`
	AppMemoryPeakBytes     *int64   `json:"appMemoryPeakBytes"`
	AppContainers          *int     `json:"appContainers"`
	TimingIntervals        int      `json:"timingIntervals"`
	MaxConcurrent          *int     `json:"maxConcurrentInvocations"`
	OverlappingInvocations *int     `json:"overlappingInvocations"`
	OverlapPairs           *int64   `json:"overlapPairs"`
	CallbackOrderVariants  int      `json:"callbackOrderVariants"`
	FailedInvocations      int64    `json:"failedInvocations"`
	RedisMessageReclaims   int64    `json:"redisMessageReclaims"`
	HandlerRetries         int64    `json:"handlerRetries"`
	UnresolvedDeliveries   int64    `json:"unresolvedDeliveries"`
	SettlementDetail       string   `json:"settlementDetail"`
	Correctness            string   `json:"correctness"`
}

type runtimeBaselineResult struct {
	Scenario            string                          `json:"scenario"`
	Workload            string                          `json:"workload"`
	Broker              string                          `json:"broker"`
	BrokerVersion       string                          `json:"brokerVersion"`
	RuntimeID           string                          `json:"runtimeId"`
	RuntimeBase         string                          `json:"runtimeBase"`
	RuntimeVersion      string                          `json:"runtimeVersion"`
	Profile             string                          `json:"profile"`
	Topology            string                          `json:"topology"`
	Workers             int                             `json:"workers"`
	Events              int                             `json:"events"`
	InvocationsPerEvent int                             `json:"invocationsPerEvent"`
	ExpectedInvocations int64                           `json:"expectedInvocations"`
	Apps                []runtimeBaselineApp            `json:"apps"`
	IsolatedLatency     *runtimeBaselineIsolatedLatency `json:"isolatedLatency,omitempty"`
	Median              runtimeBaselineMeasure          `json:"median"`
	Runs                []runtimeBaselineMeasure        `json:"runs"`
	Correctness         string                          `json:"correctness"`
}

type runtimeBaselineWorkerSettings struct {
	MaxBufferedEvents        int    `json:"maxBufferedEvents"`
	MaxConcurrentInvocations int    `json:"maxConcurrentInvocations"`
	MaxConcurrentBuilds      int    `json:"maxConcurrentBuilds"`
	MaxWarmContainers        int    `json:"maxWarmContainers"`
	MaxEventBytes            string `json:"maxEventBytes"`
}

type runtimeBaselineWorkload struct {
	WorkerSettings         runtimeBaselineWorkerSettings `json:"workerSettings"`
	AppConcurrency         int                           `json:"appConcurrency"`
	MemoryLimit            string                        `json:"memoryLimit"`
	CPUsLimit              string                        `json:"cpusLimit"`
	PidsLimit              int                           `json:"pidsLimit"`
	HandlerTimeout         string                        `json:"handlerTimeout"`
	ThroughputMeasuredRuns int                           `json:"throughputMeasuredRuns"`
	IsolatedMeasuredRuns   int                           `json:"isolatedMeasuredRuns"`
	WarmupEventCap         int                           `json:"warmupEventCap"`
	Profiles               map[string]string             `json:"profiles"`
	Topologies             map[string]string             `json:"topologies"`
	PublishMode            string                        `json:"publishMode"`
	OverlapTiming          string                        `json:"overlapTiming"`
	SettlementValidation   string                        `json:"settlementValidation"`
	CallbackOrder          string                        `json:"callbackOrderObservation"`
	MatrixScope            string                        `json:"matrixScope"`
	OmittedCombinations    string                        `json:"omittedCombinations"`
}

type runtimeBaselineEnvironment struct {
	Platform          runtimePlatformMetadata `json:"platform"`
	AvailableCPUs     *int                    `json:"availableCpus"`
	DockerVersion     string                  `json:"dockerVersion"`
	PostgreSQLVersion string                  `json:"postgresqlVersion"`
	Runtimes          map[string]string       `json:"runtimes"`
	Brokers           map[string]string       `json:"brokers"`
}

type runtimeBenchmarkCell struct {
	scenario string
	broker   string
	workload string
	size     int
}

func (c runtimeBenchmarkCell) key() string {
	return fmt.Sprintf("%s/%s/%s/%d", c.scenario, c.broker, c.workload, c.size)
}

func (c runtimeBenchmarkCell) subtestName() string {
	if c.workload == runtimeWorkloadIsolated {
		return c.broker + "_" + runtimeWorkloadIsolated
	}
	return fmt.Sprintf("%s_%s_%d", c.broker, c.workload, c.size)
}

func runtimeBenchmarkPlannedCells() []runtimeBenchmarkCell {
	var cells []runtimeBenchmarkCell
	for _, sc := range runtimeBenchmarkScenarios() {
		for _, broker := range []string{"redis", "nats"} {
			cells = append(cells, runtimeBenchmarkCell{
				scenario: sc.name, broker: broker,
				workload: runtimeWorkloadIsolated, size: 1,
			})
			for _, size := range sc.sizes {
				cells = append(cells, runtimeBenchmarkCell{
					scenario: sc.name, broker: broker,
					workload: runtimeWorkloadThroughput, size: size,
				})
			}
		}
	}
	return cells
}

type runtimeBaselineCell struct {
	Scenario string `json:"scenario"`
	Broker   string `json:"broker"`
	Workload string `json:"workload"`
	Size     int    `json:"events"`
	Subtest  string `json:"subtest"`
	Status   string `json:"status"`
}

type runtimeBaselineFailure struct {
	Scenario string `json:"scenario,omitempty"`
	Broker   string `json:"broker,omitempty"`
	Workload string `json:"workload,omitempty"`
	Size     int    `json:"events,omitempty"`
	Stage    string `json:"stage"`
	Error    string `json:"error"`
}

type runtimeBaselineDocument struct {
	SchemaVersion  int                        `json:"schemaVersion"`
	Benchmark      string                     `json:"benchmark"`
	Status         string                     `json:"status"`
	Complete       bool                       `json:"complete"`
	ExpectedCells  int                        `json:"expectedCells"`
	CompletedCells int                        `json:"completedCells"`
	Cells          []runtimeBaselineCell      `json:"cells"`
	Failures       []runtimeBaselineFailure   `json:"failures"`
	Source         runtimeBaselineSource      `json:"source"`
	Environment    runtimeBaselineEnvironment `json:"environment"`
	Workload       runtimeBaselineWorkload    `json:"workload"`
	Results        []runtimeBaselineResult    `json:"results"`
}

func runtimeProfileDefinitions() map[string]string {
	return map[string]string{
		runtimeProfileMinimal: "handler callback only; no added work",
		runtimeProfileIO: fmt.Sprintf(
			"%d cycles of write/read/unlink of a %d-byte temporary file",
			runtimeProfileIOCycles, runtimeProfileIOBytes),
		runtimeProfileCPU: fmt.Sprintf(
			"fixed data-transformation loop (Python %d / Node %d iterations; sizing guidance calibrated with different local Python 3.15/Node 26 runtimes, not the provisioned Python 3.14/Node 24 containers; handler durations reported)",
			runtimePythonCPUProfileIterations, runtimeNodeCPUProfileIterations),
		runtimeProfileMixed: fmt.Sprintf(
			"fixed data-transformation loop (Python %d / Node %d iterations; sizing guidance calibrated with different local Python 3.15/Node 26 runtimes, not the provisioned Python 3.14/Node 24 containers) plus %d temporary-file I/O cycles",
			runtimePythonMixedCPUProfileIterations, runtimeNodeMixedCPUProfileIterations,
			runtimeProfileMixedIOCycles),
		runtimeProfileUneven: fmt.Sprintf(
			"different work per handler/app: explicit %d/%d/%dms waits plus fixed-iteration CPU; see each result's apps",
			runtimeUnevenWaitShortMs, runtimeUnevenWaitMediumMs, runtimeUnevenWaitLongMs),
		runtimeProfileSleep: fmt.Sprintf("%dms simulated sleep in the handler", runtimeSimulatedSleepMs),
	}
}

func runtimeTopologyDefinitions() map[string]string {
	return map[string]string{
		runtimeTopologySingle:   "one app with one matching handler per event",
		runtimeTopologySameApp:  "one app with multiple matching handlers per event; distinct app/handler invocation identities",
		runtimeTopologyCrossApp: "multiple apps each with a matching handler per event; distinct app/handler invocation identities",
	}
}

func runtimeMatrixScope() (string, string) {
	return "bounded representative matrix; same-app and cross-app invocation identities use distinct app/handler identities; not a full Cartesian product of profiles, topologies, runtimes, fanouts, and sizes",
		"no 10-handler same-app cell (cross-app 10-handler I/O is covered); same-app I/O fanout covers 3 Node and 3 and 5 Python handlers; cross-app I/O fanout covers 3, 5, and 10 only in Python; CPU and mixed profiles stay at 2 handlers in Node; minimal same-app covers 3 Node handlers and minimal cross-app covers 2 Python apps; uneven covers 4 cross-app Python apps with explicit 10/50/100ms waits plus fixed-iteration CPU at 200 throughput events; fanout I/O cells use 500 throughput events; no fanout cell runs 10k events; no single profile is repeated across every fanout size, runtime, and topology; fixed CPU iteration calibration is local sizing guidance using Python 3.15/Node 26 rather than the provisioned Python 3.14/Node 24 containers, and container handler durations are reported rather than assumed equal"
}

func captureRuntimePlatformMetadata() runtimePlatformMetadata {
	osName := stdruntime.GOOS
	if data, err := os.ReadFile("/etc/os-release"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if value, ok := strings.CutPrefix(line, "PRETTY_NAME="); ok {
				osName = strings.Trim(value, "\"")
				break
			}
		}
	}
	kernel := "unknown"
	if data, err := os.ReadFile("/proc/sys/kernel/osrelease"); err == nil {
		if value := strings.TrimSpace(string(data)); value != "" {
			kernel = value
		}
	}
	return runtimePlatformMetadata{
		OS: osName, Kernel: kernel, Arch: stdruntime.GOARCH,
		GoVersion: stdruntime.Version(),
	}
}

func captureRuntimeSourceMetadata(
	root string, exclude ...string,
) (runtimeBaselineSource, error) {
	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return runtimeBaselineSource{}, fmt.Errorf("resolve source root: %w", err)
	}
	exclusions, err := runtimeResolveSourceExclusions(rootAbs, exclude)
	if err != nil {
		return runtimeBaselineSource{}, err
	}
	fingerprint, err := runtimeSourceTreeFingerprintExcluding(rootAbs, exclusions)
	if err != nil {
		return runtimeBaselineSource{}, err
	}
	head := "unavailable"
	if headBytes, err := runtimeGitOutput(rootAbs, "rev-parse", "HEAD"); err == nil {
		if value := strings.TrimSpace(string(headBytes)); value != "" {
			head = value
		}
	}
	dirty := false
	if status, err := runtimeGitOutput(rootAbs,
		"status", "--porcelain=v1", "-z", "--untracked-files=all"); err == nil {
		dirty = len(runtimeFilterSourceStatus(status, exclusions...)) > 0
	}
	return runtimeBaselineSource{
		Head:                head,
		WorktreeFingerprint: fingerprint,
		Dirty:               dirty,
		FingerprintMethod:   runtimeSourceFingerprintMode,
	}, nil
}

func runtimeSourceTreeFingerprint(root string, exclude ...string) (string, error) {
	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("resolve source root: %w", err)
	}
	exclusions, err := runtimeResolveSourceExclusions(rootAbs, exclude)
	if err != nil {
		return "", err
	}
	return runtimeSourceTreeFingerprintExcluding(rootAbs, exclusions)
}

// runtimeResolveSourceExclusions keeps only directories strictly inside the
// source root so an outside or root-level override can never suppress hashing.
func runtimeResolveSourceExclusions(
	rootAbs string, raw []string,
) ([]string, error) {
	exclusions := make([]string, 0, len(raw))
	for _, path := range raw {
		path = strings.TrimSpace(path)
		if path == "" {
			continue
		}
		abs := filepath.FromSlash(path)
		if !filepath.IsAbs(abs) {
			abs = filepath.Join(rootAbs, abs)
		}
		abs, err := filepath.Abs(abs)
		if err != nil {
			return nil, fmt.Errorf("resolve source exclusion %q: %w", path, err)
		}
		rel, err := filepath.Rel(rootAbs, abs)
		if err != nil {
			return nil, fmt.Errorf("resolve source exclusion %q: %w", path, err)
		}
		if rel == "." || rel == ".." ||
			strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			continue
		}
		clean := filepath.ToSlash(filepath.Clean(rel))
		if clean != "" && clean != "." {
			exclusions = append(exclusions, clean)
		}
	}
	return exclusions, nil
}

func runtimeSourceTreeFingerprintExcluding(
	root string, exclusions []string,
) (string, error) {
	hash := sha256.New()
	writeHashPart := func(label string, data []byte) {
		_, _ = hash.Write([]byte(label))
		_, _ = hash.Write([]byte{0})
		_, _ = hash.Write(data)
		_, _ = hash.Write([]byte{0})
	}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if entry.IsDir() {
			if rel == "." {
				return nil
			}
			if rel == ".git" || rel == "benchmarks/artifacts" ||
				runtimeSourceExcludedPath(rel, exclusions) {
				return filepath.SkipDir
			}
			return nil
		}
		if runtimeSourceExcludedPath(rel, exclusions) {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		writeHashPart("path", []byte(rel))
		writeHashPart("mode", []byte(info.Mode().String()))
		switch {
		case info.Mode()&os.ModeSymlink != 0:
			target, err := os.Readlink(path)
			if err != nil {
				return fmt.Errorf("read source symlink %s: %w", rel, err)
			}
			writeHashPart("symlink", []byte(target))
		case info.Mode().IsRegular():
			file, err := os.Open(path)
			if err != nil {
				return fmt.Errorf("open source file %s: %w", rel, err)
			}
			_, _ = hash.Write([]byte("file"))
			_, _ = hash.Write([]byte{0})
			_, copyErr := io.Copy(hash, file)
			closeErr := file.Close()
			_, _ = hash.Write([]byte{0})
			if copyErr != nil {
				return fmt.Errorf("hash source file %s: %w", rel, copyErr)
			}
			if closeErr != nil {
				return fmt.Errorf("close source file %s: %w", rel, closeErr)
			}
		default:
			writeHashPart("other", []byte(info.Mode().String()))
		}
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("fingerprint source tree: %w", err)
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func runtimeSourceExcludedPath(path string, exclusions []string) bool {
	clean := strings.TrimPrefix(
		filepath.ToSlash(filepath.Clean(filepath.FromSlash(path))), "./")
	for _, exclusion := range exclusions {
		exclusion = strings.TrimPrefix(
			filepath.ToSlash(filepath.Clean(filepath.FromSlash(exclusion))), "./")
		if exclusion == "" || exclusion == "." {
			continue
		}
		if clean == exclusion ||
			strings.HasPrefix(clean, exclusion+"/") {
			return true
		}
	}
	return false
}

func runtimeFilterSourceStatus(status []byte, exclusions ...string) []byte {
	entries := bytes.Split(status, []byte{0})
	filtered := make([]byte, 0, len(status))
	appendEntry := func(entry []byte) {
		filtered = append(filtered, entry...)
		filtered = append(filtered, 0)
	}
	for i := 0; i < len(entries); i++ {
		entry := entries[i]
		if len(entry) == 0 || len(entry) < 3 {
			continue
		}
		code, path := entry[:2], string(entry[3:])
		var original string
		rename := code[0] == 'R' || code[0] == 'C' ||
			code[1] == 'R' || code[1] == 'C'
		if rename && i+1 < len(entries) {
			original = string(entries[i+1])
			i++
		}
		if runtimeArtifactSourcePath(path) || runtimeArtifactSourcePath(original) ||
			runtimeSourceExcludedPath(path, exclusions) ||
			runtimeSourceExcludedPath(original, exclusions) {
			continue
		}
		appendEntry(entry)
		if rename {
			appendEntry([]byte(original))
		}
	}
	return filtered
}

func runtimeArtifactSourcePath(path string) bool {
	clean := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(filepath.FromSlash(path))), "./")
	return clean == "benchmarks/artifacts" ||
		strings.HasPrefix(clean, "benchmarks/artifacts/")
}

func runtimeGitOutput(root string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	fullArgs := append([]string{"-C", root}, args...)
	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0", "LC_ALL=C")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git %s: %w: %s",
			strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

func prepareRuntimeBenchmarkOutput(root string, now time.Time) (runtimeBenchmarkOutput, error) {
	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return runtimeBenchmarkOutput{}, fmt.Errorf("resolve repository root: %w", err)
	}
	base, defaultBase, err := runtimeBenchmarkOutputBase(rootAbs)
	if err != nil {
		return runtimeBenchmarkOutput{}, err
	}
	if err := ensureRuntimeArtifactDirectory(base); err != nil {
		return runtimeBenchmarkOutput{}, fmt.Errorf("prepare runtime benchmark output base %s: %w", base, err)
	}
	stamp := now.UTC().Format("20060102T150405Z")
	for attempt := 0; ; attempt++ {
		runID := stamp
		if attempt > 0 {
			runID = fmt.Sprintf("%s-%d", stamp, attempt)
		}
		dir := filepath.Join(base, runID)
		if err := os.Mkdir(dir, 0o755); err != nil {
			if os.IsExist(err) {
				continue
			}
			return runtimeBenchmarkOutput{}, fmt.Errorf("create runtime benchmark run directory %s: %w", dir, err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			return runtimeBenchmarkOutput{}, fmt.Errorf("set permissions on runtime benchmark run directory %s: %w", dir, err)
		}
		return runtimeBenchmarkOutput{
			runID:       runID,
			base:        base,
			dir:         dir,
			resultsPath: filepath.Join(dir, runtimeResultsFileName),
			summaryPath: filepath.Join(dir, runtimeSummaryFileName),
			defaultBase: defaultBase,
		}, nil
	}
}

func runtimeBenchmarkOutputBase(rootAbs string) (string, bool, error) {
	raw := strings.TrimSpace(os.Getenv(runtimeBenchmarkOutputEnv))
	if raw == "" {
		return filepath.Join(rootAbs, filepath.FromSlash(runtimeArtifactsRelDir)), true, nil
	}
	base := filepath.FromSlash(raw)
	if !filepath.IsAbs(base) {
		base = filepath.Join(rootAbs, base)
	}
	base = filepath.Clean(base)
	if info, err := os.Stat(base); err == nil && !info.IsDir() {
		return "", false, fmt.Errorf("%s=%q is not a directory", runtimeBenchmarkOutputEnv, raw)
	} else if err != nil && !os.IsNotExist(err) {
		return "", false, fmt.Errorf("check %s=%q: %w", runtimeBenchmarkOutputEnv, raw, err)
	}
	return base, false, nil
}

func runtimeResultsSummaryPath(resultsPath string) string {
	return filepath.Join(filepath.Dir(resultsPath), runtimeSummaryFileName)
}

func encodeRuntimeBaseline(doc runtimeBaselineDocument) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(doc); err != nil {
		return nil, fmt.Errorf("encode baseline: %w", err)
	}
	data := buf.Bytes()
	if !json.Valid(data) {
		return nil, fmt.Errorf("encoded baseline is not valid JSON")
	}
	return data, nil
}

func writeRuntimeBaselineArtifacts(
	resultsPath string, doc runtimeBaselineDocument, summary string,
) (string, string, error) {
	if strings.TrimSpace(summary) == "" || !utf8.ValidString(summary) {
		return "", "", fmt.Errorf("runtime benchmark summary is empty or invalid UTF-8")
	}
	if !strings.HasSuffix(summary, "\n") {
		summary += "\n"
	}
	data, err := encodeRuntimeBaseline(doc)
	if err != nil {
		return "", "", err
	}
	summaryPath := runtimeResultsSummaryPath(resultsPath)
	if err := writeAtomicRuntimeArtifact(resultsPath, data); err != nil {
		return "", "", fmt.Errorf("write runtime benchmark results: %w", err)
	}
	if err := writeAtomicRuntimeArtifact(summaryPath, []byte(summary)); err != nil {
		return "", "", fmt.Errorf("write runtime benchmark summary: %w", err)
	}
	if err := validateRuntimeBaselineArtifacts(resultsPath, summaryPath); err != nil {
		return "", "", err
	}
	return resultsPath, summaryPath, nil
}

func writeRuntimeBenchmarkArtifacts(
	root string, output runtimeBenchmarkOutput,
	doc runtimeBaselineDocument, summary string,
) (string, string, error) {
	resultsPath, summaryPath, err := writeRuntimeBaselineArtifacts(
		output.resultsPath, doc, summary)
	if err != nil {
		return "", "", err
	}
	// Best effort: bind-mount filesystems can reject ownership changes. The
	// default generated base adopts ownership in place only and keeps its
	// existing permissions; pre-existing runs are never traversed or rewritten.
	// Optional override bases keep their owner.
	_ = adoptRuntimeArtifactOwnership(root, output)
	if err := setRuntimeArtifactModes(
		output.dir, resultsPath, summaryPath); err != nil {
		return "", "", err
	}
	return resultsPath, summaryPath, nil
}

func adoptRuntimeArtifactOwnership(
	root string, output runtimeBenchmarkOutput,
) error {
	info, err := os.Stat(root)
	if err != nil {
		return err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}
	uid, gid := int(stat.Uid), int(stat.Gid)
	paths := []string{output.dir, output.resultsPath, output.summaryPath}
	if output.defaultBase && output.base != "" {
		paths = append([]string{output.base}, paths...)
	}
	var firstErr error
	for _, path := range paths {
		if err := os.Chown(path, uid, gid); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func setRuntimeArtifactModes(
	dir string, files ...string,
) error {
	if err := os.Chmod(dir, 0o755); err != nil {
		return fmt.Errorf("set artifact directory permissions %s: %w", dir, err)
	}
	for _, file := range files {
		if err := os.Chmod(file, 0o644); err != nil {
			return fmt.Errorf("set artifact file permissions %s: %w", file, err)
		}
	}
	return nil
}

func ensureRuntimeArtifactDirectory(path string) error {
	if info, err := os.Stat(path); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%s is not a directory", path)
		}
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.MkdirAll(path, 0o755); err != nil {
		return err
	}
	return os.Chmod(path, 0o755)
}

func writeAtomicRuntimeArtifact(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := ensureRuntimeArtifactDirectory(dir); err != nil {
		return fmt.Errorf("prepare output directory %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".runtime-results-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary artifact: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0o644); err != nil {
		cleanup()
		return fmt.Errorf("chmod temporary artifact: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return fmt.Errorf("write temporary artifact: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("close temporary artifact: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("rename artifact into %s: %w", path, err)
	}
	return nil
}

func validateRuntimeBaselineArtifacts(baselinePath, summaryPath string) error {
	baselineBytes, err := os.ReadFile(baselinePath)
	if err != nil {
		return fmt.Errorf("read baseline back: %w", err)
	}
	if !json.Valid(baselineBytes) {
		return fmt.Errorf("baseline %s is not valid JSON", baselinePath)
	}
	summaryBytes, err := os.ReadFile(summaryPath)
	if err != nil {
		return fmt.Errorf("read summary back: %w", err)
	}
	if len(bytes.TrimSpace(summaryBytes)) == 0 || !utf8.Valid(summaryBytes) {
		return fmt.Errorf("summary %s is empty or invalid UTF-8", summaryPath)
	}
	return nil
}

func buildRuntimeBaselineDocument(
	results []runtimeScenarioResult, info runtimeReportInfo,
	failures []runtimeBaselineFailure,
) runtimeBaselineDocument {
	brokers := make(map[string]string)
	for broker := range info.brokers {
		brokers[broker] = info.brokers[broker]
	}
	for _, result := range results {
		version := brokers[result.broker]
		if result.brokerVersion != "" {
			version = result.brokerVersion
		}
		if version == "" {
			version = "unknown"
		}
		brokers[result.broker] = version
	}
	runtimes := make(map[string]string, len(info.versions))
	for runtimeID, version := range info.versions {
		runtimes[runtimeID] = version
	}
	sorted := append([]runtimeScenarioResult(nil), results...)
	sort.SliceStable(sorted, func(i, j int) bool {
		a, b := sorted[i], sorted[j]
		if a.scenario != b.scenario {
			return a.scenario < b.scenario
		}
		if a.workload != b.workload {
			return a.workload < b.workload
		}
		if a.broker != b.broker {
			return a.broker < b.broker
		}
		return a.size < b.size
	})
	exported := make([]runtimeBaselineResult, 0, len(sorted))
	for _, result := range sorted {
		exported = append(exported, runtimeBaselineResultFromScenario(result))
	}
	matrixScope, omitted := runtimeMatrixScope()
	var availableCPUs *int
	if info.availableCPUs > 0 {
		cpus := info.availableCPUs
		availableCPUs = &cpus
	}
	dockerVersion := info.dockerVersion
	if dockerVersion == "" {
		dockerVersion = "unavailable"
	}
	postgresVersion := info.postgresVersion
	if postgresVersion == "" {
		postgresVersion = "unavailable"
	}
	cells, completed := runtimeBaselineCellStatuses(results, failures)
	complete := completed == len(cells) && len(failures) == 0
	status := "incomplete"
	if complete {
		status = "complete"
	}
	exportedFailures := append([]runtimeBaselineFailure(nil), failures...)
	if exportedFailures == nil {
		exportedFailures = []runtimeBaselineFailure{}
	}
	return runtimeBaselineDocument{
		SchemaVersion:  runtimeBaselineSchemaVersion,
		Benchmark:      runtimeBaselineName,
		Status:         status,
		Complete:       complete,
		ExpectedCells:  len(cells),
		CompletedCells: completed,
		Cells:          cells,
		Failures:       exportedFailures,
		Source:         info.source,
		Environment: runtimeBaselineEnvironment{
			Platform:          info.platform,
			AvailableCPUs:     availableCPUs,
			DockerVersion:     dockerVersion,
			PostgreSQLVersion: postgresVersion,
			Runtimes:          runtimes,
			Brokers:           brokers,
		},
		Workload: runtimeBaselineWorkload{
			WorkerSettings:         runtimeBaselineWorkerSettingsFrom(info.settings),
			AppConcurrency:         info.appConcurrency,
			MemoryLimit:            info.memoryLimit,
			CPUsLimit:              info.cpusLimit,
			PidsLimit:              info.pidsLimit,
			HandlerTimeout:         runtimeHandlerTimeout,
			ThroughputMeasuredRuns: measuredRuns,
			IsolatedMeasuredRuns:   info.isolatedRuns,
			WarmupEventCap:         runtimeBenchmarkWarmupCap,
			Profiles:               runtimeProfileDefinitions(),
			Topologies:             runtimeTopologyDefinitions(),
			PublishMode:            "events are published sequentially one-by-one while the prepared worker consumes; publish may overlap execution",
			OverlapTiming:          "handler-reported start/end wall-clock timestamps, clamped to the event publish/callback arrival window; fallback arrival minus handler work; overlap is observed from intervals, never assumed",
			SettlementValidation:   "Redis group PEL/lag zero; NATS consumer pending and ack-pending and WorkQueue stream messages zero; exact distinct app/handler callback counts and per-handler metrics; zero failed invocations, zero handler retries, zero DLQ entries, and zero PostgreSQL DLQ rows; Redis message reclaims are reported per run and do not alone fail correctness",
			CallbackOrder:          "callback arrival order variants versus configured app/handler order are recorded as observations only and never fail correctness",
			MatrixScope:            matrixScope,
			OmittedCombinations:    omitted,
		},
		Results: exported,
	}
}

func runtimeBaselineCellStatuses(
	results []runtimeScenarioResult, failures []runtimeBaselineFailure,
) ([]runtimeBaselineCell, int) {
	resultStatus := make(map[string]string, len(results))
	for _, result := range results {
		key := runtimeBenchmarkCell{
			scenario: result.scenario, broker: result.broker,
			workload: result.workload, size: result.size,
		}.key()
		if result.med.correctness == "OK" {
			resultStatus[key] = "complete"
		} else {
			resultStatus[key] = "failed"
		}
	}
	failed := make(map[string]bool, len(failures))
	for _, failure := range failures {
		if failure.Scenario == "" || failure.Broker == "" ||
			failure.Workload == "" {
			continue
		}
		key := runtimeBenchmarkCell{
			scenario: failure.Scenario, broker: failure.Broker,
			workload: failure.Workload, size: failure.Size,
		}.key()
		failed[key] = true
	}
	planned := runtimeBenchmarkPlannedCells()
	cells := make([]runtimeBaselineCell, 0, len(planned))
	completed := 0
	for _, cell := range planned {
		status := "missing"
		if resultStatus[cell.key()] == "complete" && !failed[cell.key()] {
			status = "complete"
			completed++
		} else if resultStatus[cell.key()] == "failed" || failed[cell.key()] {
			status = "failed"
		}
		cells = append(cells, runtimeBaselineCell{
			Scenario: cell.scenario,
			Broker:   cell.broker,
			Workload: cell.workload,
			Size:     cell.size,
			Subtest:  cell.subtestName(),
			Status:   status,
		})
	}
	return cells, completed
}

func runtimeBaselineWorkerSettingsFrom(settings runtimeWorkerSettings) runtimeBaselineWorkerSettings {
	return runtimeBaselineWorkerSettings{
		MaxBufferedEvents:        settings.maxBufferedEvents,
		MaxConcurrentInvocations: settings.maxConcurrentInvocations,
		MaxConcurrentBuilds:      settings.maxConcurrentBuilds,
		MaxWarmContainers:        settings.maxWarmContainers,
		MaxEventBytes:            settings.maxEventBytes,
	}
}

func runtimeBaselineResultFromScenario(res runtimeScenarioResult) runtimeBaselineResult {
	median := runtimeBaselineMeasureFromRun(res.med, false)
	runs := make([]runtimeBaselineMeasure, 0, len(res.runs))
	for _, run := range res.runs {
		runs = append(runs, runtimeBaselineMeasureFromRun(run, true))
	}
	brokerVersion := res.brokerVersion
	if brokerVersion == "" {
		brokerVersion = "unknown"
	}
	return runtimeBaselineResult{
		Scenario:            res.scenario,
		Workload:            res.workload,
		Broker:              res.broker,
		BrokerVersion:       brokerVersion,
		RuntimeID:           res.runtimeID,
		RuntimeBase:         res.runtimeBase,
		RuntimeVersion:      res.runtimeVer,
		Profile:             res.profile,
		Topology:            res.topology,
		Workers:             res.workers,
		Events:              res.size,
		InvocationsPerEvent: res.handlersPerEv,
		ExpectedInvocations: int64(res.size * res.handlersPerEv),
		Apps:                res.apps,
		IsolatedLatency:     runtimeBaselineIsolatedLatencyFrom(res),
		Median:              median,
		Runs:                runs,
		Correctness:         res.med.correctness,
	}
}

func runtimeBaselineIsolatedLatencyFrom(res runtimeScenarioResult) *runtimeBaselineIsolatedLatency {
	if res.workload != runtimeWorkloadIsolated || len(res.runs) == 0 {
		return nil
	}
	samples := make([]float64, 0, len(res.runs))
	for _, run := range res.runs {
		samples = append(samples, float64(run.eventP50)/float64(time.Millisecond))
	}
	sort.Float64s(samples)
	return &runtimeBaselineIsolatedLatency{
		Samples:   len(samples),
		MedianMs:  runtimeFloatPercentile(samples, 0.50),
		P95Ms:     runtimeFloatPercentile(samples, 0.95),
		MaxMs:     samples[len(samples)-1],
		SamplesMs: samples,
	}
}

func runtimeBaselineMeasureFromRun(run runtimeRunResult, includeRun bool) runtimeBaselineMeasure {
	var maxConcurrent *int
	var overlapping *int
	var overlapPairs *int64
	if run.timingIntervals > 0 {
		maxValue := run.maxConcurrent
		overlapValue := run.overlapInvocations
		pairsValue := run.overlapPairs
		maxConcurrent = &maxValue
		overlapping = &overlapValue
		overlapPairs = &pairsValue
	}
	measure := runtimeBaselineMeasure{
		PublishSeconds:         run.publishDur.Seconds(),
		ExecSeconds:            run.execDur.Seconds(),
		SettleSeconds:          run.settleDur.Seconds(),
		TotalSeconds:           run.totalDur.Seconds(),
		PublishEventsPerSecond: run.pubRate,
		InvocationsPerSecond:   run.invRate,
		SettledEventsPerSecond: run.settledRate,
		CompletedEvents:        run.completedEv,
		CompletedInvocations:   run.completedInv,
		EventLatencyP50Ms:      float64(run.eventP50) / float64(time.Millisecond),
		EventLatencyP95Ms:      float64(run.eventP95) / float64(time.Millisecond),
		EventLatencyP99Ms:      float64(run.eventP99) / float64(time.Millisecond),
		HandlerWorkP50Ms:       run.handlerP50Ms,
		HandlerWorkP95Ms:       run.handlerP95Ms,
		RelayHandlerMeanMs:     run.handlerMeanMs,
		RelayCPUSeconds:        runtimeNullableFloat(run.workerCPU),
		RelayRSSPeakBytes:      runtimeNullableInt64(run.workerRSSPeak),
		BrokerCPUSeconds:       runtimeNullableFloat(run.brokerCPU),
		BrokerCPUMaxPercent:    runtimeNullableFloat(run.brokerCPUMax),
		BrokerMemoryPeakBytes:  runtimeNullableInt64(run.brokerMemPeak),
		AppCPUSeconds:          runtimeNullableFloat(run.appCPU),
		AppMemoryPeakBytes:     runtimeNullableInt64(run.appMemPeak),
		AppContainers:          runtimeNullableInt(run.appContainers),
		TimingIntervals:        run.timingIntervals,
		MaxConcurrent:          maxConcurrent,
		OverlappingInvocations: overlapping,
		OverlapPairs:           overlapPairs,
		CallbackOrderVariants:  run.orderDeviations,
		FailedInvocations:      run.failedInv,
		RedisMessageReclaims:   run.redisMessageReclaims,
		HandlerRetries:         run.handlerRetries,
		UnresolvedDeliveries:   run.unresolved,
		SettlementDetail:       run.settlementText,
		Correctness:            run.correctness,
	}
	if includeRun {
		measure.Run = run.run
	}
	return measure
}

var (
	runtimeDiagnosticURIPattern   = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://[^\s",;)]+`)
	runtimeDiagnosticEventPattern = regexp.MustCompile(`run[0-9]{6}-[0-9]{6}`)
)

func runtimeSanitizeFailureMessage(
	message string, apps []runtimeAppFixture,
) string {
	names := make([]runtimeAppFixture, 0, len(apps))
	names = append(names, apps...)
	sort.Slice(names, func(i, j int) bool {
		return len(names[i].name) > len(names[j].name)
	})
	for _, app := range names {
		if app.name == "" {
			continue
		}
		message = strings.ReplaceAll(message, app.name, "app:"+app.spec.label)
	}
	message = runtimeDiagnosticURIPattern.ReplaceAllString(message, "<uri>")
	message = runtimeDiagnosticEventPattern.ReplaceAllString(message, "<event>")
	message = strings.ToValidUTF8(message, "\uFFFD")
	message = strings.Join(strings.Fields(message), " ")
	if len(message) > 1024 {
		cut := 1024
		for cut > 0 && !utf8.RuneStart(message[cut]) {
			cut--
		}
		message = message[:cut]
	}
	return message
}

func runtimeNullableFloat(value float64) *float64 {
	if value < 0 {
		return nil
	}
	v := value
	return &v
}

func runtimeNullableInt64(value int64) *int64 {
	if value < 0 {
		return nil
	}
	v := value
	return &v
}

func runtimeNullableInt(value int) *int {
	if value < 0 {
		return nil
	}
	v := value
	return &v
}
