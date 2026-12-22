//go:build benchmark

package benchmarks

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	redispkg "relay/internal/broker/redis"
	"relay/internal/testutil"
)

const (
	redisSettlementConsumer        = "benchsettlement"
	redisSettlementGroup           = "benchsettlementgroup"
	redisSettlementTerminalField   = "__terminal"
	redisSettlementClassification  = "__classification"
	redisSettlementMetadataField   = "__bench_settlement_ready"
	redisSettlementMetadataClear   = "clear"
	redisSettlementMetadataBlock   = "blocked"
	redisSettlementRetentionMs     = int64(60 * time.Second / time.Millisecond)
	redisSettlementSequentialOps   = 60
	redisSettlementIndependentWrk  = 4
	redisSettlementIndependentOps  = 15
	redisSettlementSameWorkers     = 4
	redisSettlementSameDeliveries  = 12
	redisSettlementStateDeliveries = 8
	redisSettlementPayload         = `{"bench":{"kind":"settlement","phase":"3.4.1"}}`
)

var redisSettlementCardinalities = []int{0, 1, 3, 10, 100, 1000}

type settlementVariantKind int

const (
	settlementBaselineAck settlementVariantKind = iota
	settlementFullHGetAllLua
	settlementDiscoveryHGetAll
	settlementMetadataHGet
)

type settlementVariant struct {
	name string
	kind settlementVariantKind
}

var redisSettlementVariants = []settlementVariant{
	{name: "baseline_ack", kind: settlementBaselineAck},
	{name: "full_hgetall_lua", kind: settlementFullHGetAllLua},
	{name: "discovery_hgetall_client", kind: settlementDiscoveryHGetAll},
	{name: "metadata_hget_ack", kind: settlementMetadataHGet},
}

type settlementWorkloadKind int

const (
	settlementSequential settlementWorkloadKind = iota
	settlementConcurrentIndependent
	settlementConcurrentSame
)

type settlementWorkload struct {
	name string
	kind settlementWorkloadKind
}

var redisSettlementWorkloads = []settlementWorkload{
	{name: "sequential", kind: settlementSequential},
	{name: "concurrent_independent", kind: settlementConcurrentIndependent},
	{name: "concurrent_same_delivery", kind: settlementConcurrentSame},
}

type redisSettlementScripts struct {
	baseline *goredis.Script
	full     *goredis.Script
	metadata *goredis.Script
}

type settlementProfile struct {
	cardinality   int
	matched       []string
	matchedSet    map[string]struct{}
	seedFields    []any
	metadataValue string
}

type settlementFixture struct {
	index      int
	id         string
	key        string
	matched    []string
	matchedSet map[string]struct{}
}

type settlementReply struct {
	status   int64
	removed  int64
	retained int64
}

type settlementObservation struct {
	fixtureIndex int
	latency      time.Duration
	reply        settlementReply
	err          error
}

type settlementRunResult struct {
	warmup       bool
	deliveries   int
	calls        int
	wall         time.Duration
	p50          time.Duration
	p95          time.Duration
	p99          time.Duration
	mean         time.Duration
	latencySD    time.Duration
	throughput   float64
	redisCmds    map[string]int64
	redisCPU     float64
	redisMemFrom int64
	redisMemTo   int64
	clientCPU    float64
	allocBytes   uint64
	allocs       uint64
	preHashB     int64
	postHashB    int64
}

type settlementCellResult struct {
	cardinality int
	variant     string
	workload    string
	runs        []settlementRunResult

	medP50          time.Duration
	medP95          time.Duration
	medP99          time.Duration
	medMean         time.Duration
	p50SD           time.Duration
	p95SD           time.Duration
	p99SD           time.Duration
	meanSD          time.Duration
	medThroughput   float64
	medRedisCPUMs   float64
	medMemFrom      int64
	medMemDelta     float64
	medAllocs       float64
	medAllocBytes   float64
	medPreHashB     int64
	medPostHashB    int64
	callCount       int
	deliveryCount   int
	commandsPerCall map[string]float64
}

type settlementStateScenario struct {
	name            string
	description     string
	matched         []string
	fields          []any
	metadataValue   string
	expectBaseline  bool
	expectFull      bool
	expectDiscovery bool
	expectMetadata  bool
}

type settlementStateVariantResult struct {
	scenario    string
	description string
	variant     string
	expected    string
	observed    string
	calls       int
	p50         time.Duration
	mean        time.Duration
}

// TestRedisSettlementBenchmark compares Redis settlement-boundary variants at
// invocation-marker cardinalities 0, 1, 3, 10, 100, and 1000 against real
// Redis, then exercises representative delivery-state fixtures. Cardinality 0
// seeds the production-like __classification-only hash; it is not an absent
// key. The cardinality matrix uses valid exhausted settlements covered by the
// supplied matched set. Delivery-state fixtures separately cover completed,
// mixed/exhausted, elapsed and future active markers, retryable markers,
// malformed markers, legacy metadata, and uncovered/missing markers.
func TestRedisSettlementBenchmark(t *testing.T) {
	cli := testutil.RequireRedis(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	stream := testutil.UniqueName(t, "settlementrd")
	prefix := "relay:invocation:" +
		redispkg.EncodeComponent(stream) + ":" +
		redispkg.EncodeComponent(redisSettlementGroup) + ":"
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(
			context.Background(), 60*time.Second)
		defer ccancel()
		_ = cli.Del(cctx, stream,
			redispkg.GroupGenerationKey(
				stream, redisSettlementGroup)).Err()
		deletePrefixKeys(cctx, cli, prefix)
	})
	if _, err := cli.XGroupCreateMkStream(
		ctx, stream, redisSettlementGroup, "0",
	).Result(); err != nil &&
		!strings.Contains(err.Error(), "BUSYGROUP") {
		t.Fatalf("create settlement group: %v", err)
	}
	// EnsureGroupGeneration supplies the generation token the production ACK
	// script checks, and tolerates the already-created test group.
	_, generation, err := redispkg.EnsureGroupGeneration(
		ctx, cli, stream, redisSettlementGroup)
	if err != nil {
		t.Fatalf("ensure settlement generation: %v", err)
	}
	scripts := loadRedisSettlementScripts(t)
	environment := redisSettlementEnvironment(t, ctx, cli)

	var results []settlementCellResult
	for _, cardinality := range redisSettlementCardinalities {
		profile := newSettlementProfile(cardinality)
		for _, variant := range redisSettlementVariants {
			for _, workload := range redisSettlementWorkloads {
				variant, workload := variant, workload
				name := fmt.Sprintf("%s/n%d/%s",
					variant.name, cardinality, workload.name)
				t.Run(name, func(t *testing.T) {
					res := redisSettlementCell(
						t, ctx, cli, stream, generation, scripts,
						profile, variant, workload)
					results = append(results, res)
				})
			}
		}
	}

	stateResults := runRedisSettlementStateFixtures(
		t, ctx, cli, stream, generation, scripts)

	t.Log("\n" + renderRedisSettlementReport(
		environment, results, stateResults))
}

func loadRedisSettlementScripts(t *testing.T) redisSettlementScripts {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve benchmark source path")
	}
	luaDir := filepath.Join(filepath.Dir(file), "..",
		"internal", "broker", "redis", "lua")
	read := func(name string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(luaDir, name))
		if err != nil {
			t.Fatalf("read production Lua %s: %v", name, err)
		}
		return string(b)
	}
	helpers := read("invocation_helpers.lua")
	ack := read("ack_and_retain_terminal.lua")
	return redisSettlementScripts{
		baseline: goredis.NewScript(ack),
		full:     goredis.NewScript(helpers + "\n" + fullScanPrefix + ack),
		metadata: goredis.NewScript(metadataPrefix + ack),
	}
}

// fullScanPrefix is the benchmark's full HGETALL settlement gate. It duplicates
// reserve_schedule_rejection's marker classification, plus coverage checks,
// liveness handling, and an explicit fail-closed policy for unknown markers.
// A canonical running/next_attempt_at marker with a future deadline refuses;
// an elapsed deadline permits settlement and marks a supplied match as seen.
// Malformed or unknown non-reserved values refuse rather than silently
// treating an ambiguous historical obligation as safe to ACK. This deliberately
// differs from the lifecycle execution grammar, which treats unparseable values
// as eligible for execution (invocation_store.go); settlement is fail-closed.
const fullScanPrefix = `
local nowParts = redis.call('TIME')
local nowMs = tonumber(nowParts[1]) * 1000 + math.floor(tonumber(nowParts[2]) / 1000)
local supplied = {}
for i = 9, #ARGV do supplied[ARGV[i]] = false end
local all = redis.call('HGETALL', KEYS[1])
for i = 1, #all, 2 do
  local field = all[i]
  local value = all[i+1]
  if string.sub(field, 1, 2) ~= '__' then
    local seen = false
    if value == 'ok' then
      seen = true
    elseif parse_exhausted(value) then
      if supplied[field] == nil then return {5, 0, 0} end
      seen = true
    else
      local deadline = parse_active(value, 'running')
      if not deadline then deadline = parse_active(value, 'next_attempt_at') end
      if deadline then
        if tonumber(deadline) > nowMs then return {5, 0, 0} end
        seen = true
      else
        -- Explicit settlement fail-closed policy: malformed/unknown markers
        -- are not silently ignored even though execution eligibility fails open.
        return {5, 0, 0}
      end
    end
    if supplied[field] ~= nil then supplied[field] = seen end
  end
end
for _, seen in pairs(supplied) do
  if not seen then return {5, 0, 0} end
end
`

// metadataPrefix models a SYNTHETIC, IDEALIZED O(1) settlement gate backed by
// externally maintained metadata. Maintenance writes on classification,
// claim, retry, exhaustion, completion, removal, and legacy migration/fallback
// are NOT measured here; fixtures seed the field directly. A present hash must
// advertise "clear" (an already-terminal replay is allowed when metadata is
// absent and __terminal exists); a missing or blocked field refuses fail-closed
// with no scan fallback.
const metadataPrefix = `
local ready = redis.call('HGET', KEYS[1], ARGV[9])
if ready == false then
  if redis.call('TYPE', KEYS[1])['ok'] ~= 'none' then
    if redis.call('HEXISTS', KEYS[1], ARGV[3]) == 0 then
      return {5, 0, 0}
    end
  end
elseif ready ~= 'clear' then
  return {5, 0, 0}
end
`

func newSettlementProfile(cardinality int) settlementProfile {
	profile := settlementProfile{
		cardinality:   cardinality,
		matched:       make([]string, 0, cardinality),
		matchedSet:    make(map[string]struct{}, cardinality),
		seedFields:    make([]any, 0, 2+cardinality*2),
		metadataValue: redisSettlementMetadataClear,
	}
	// Production-like classification-only hash: even an unmatched/no-match
	// delivery has its one-time classification claim in the invocation hash.
	profile.seedFields = append(profile.seedFields,
		redisSettlementClassification, "1")
	for i := 0; i < cardinality; i++ {
		name := fmt.Sprintf("benchapp%04d/handler", i+1)
		token := fmt.Sprintf("%032x", i+1)
		profile.matched = append(profile.matched, name)
		profile.matchedSet[name] = struct{}{}
		profile.seedFields = append(profile.seedFields,
			name, "exhausted:3:"+token)
	}
	return profile
}

func redisSettlementCell(
	t *testing.T, ctx context.Context, cli *goredis.Client,
	stream, generation string, scripts redisSettlementScripts,
	profile settlementProfile, variant settlementVariant,
	workload settlementWorkload,
) settlementCellResult {
	t.Helper()
	res := settlementCellResult{
		cardinality: profile.cardinality,
		variant:     variant.name,
		workload:    workload.name,
	}
	for runIndex := 0; runIndex < warmupRuns+measuredRuns; runIndex++ {
		deliveries := redisSettlementDeliveryCount(workload.kind)
		fixtures := provisionRedisSettlementFixtures(
			t, ctx, cli, stream, profile, variant, deliveries)
		run := measureRedisSettlementRun(
			t, ctx, cli, stream, generation, scripts,
			profile, variant, workload, fixtures, runIndex < warmupRuns)
		res.runs = append(res.runs, run)
		cleanupRedisSettlementFixtures(t, ctx, cli, stream, fixtures)
	}
	return finalizeSettlementCell(res)
}

func redisSettlementDeliveryCount(kind settlementWorkloadKind) int {
	switch kind {
	case settlementSequential:
		return redisSettlementSequentialOps
	case settlementConcurrentIndependent:
		return redisSettlementIndependentWrk * redisSettlementIndependentOps
	case settlementConcurrentSame:
		return redisSettlementSameDeliveries
	default:
		panic("unknown settlement workload")
	}
}

func provisionRedisSettlementFixtures(
	t *testing.T, ctx context.Context, cli *goredis.Client,
	stream string, profile settlementProfile, variant settlementVariant,
	count int,
) []settlementFixture {
	t.Helper()
	pipe := cli.Pipeline()
	for i := 0; i < count; i++ {
		pipe.XAdd(ctx, &goredis.XAddArgs{
			Stream: stream,
			Values: map[string]any{"value": redisSettlementPayload},
		})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("seed settlement stream entries: %v", err)
	}
	streams, err := cli.XReadGroup(ctx, &goredis.XReadGroupArgs{
		Group:    redisSettlementGroup,
		Consumer: redisSettlementConsumer,
		Streams:  []string{stream, ">"},
		Count:    int64(count),
	}).Result()
	if err != nil {
		t.Fatalf("read settlement deliveries into PEL: %v", err)
	}
	if len(streams) != 1 || len(streams[0].Messages) != count {
		t.Fatalf("read %d settlement deliveries, want %d",
			settlementMessageCount(streams), count)
	}
	fixtures := make([]settlementFixture, count)
	seedPipe := cli.Pipeline()
	for i, msg := range streams[0].Messages {
		fixtures[i] = settlementFixture{
			index: i,
			id:    msg.ID,
			key: redispkg.InvocationStateKey(
				stream, redisSettlementGroup, msg.ID),
			matched:    profile.matched,
			matchedSet: profile.matchedSet,
		}
		fields := profile.seedFields
		if variant.kind == settlementMetadataHGet &&
			profile.metadataValue != "" {
			fields = append(append([]any(nil), profile.seedFields...),
				redisSettlementMetadataField, profile.metadataValue)
		}
		seedPipe.HSet(ctx, fixtures[i].key, fields...)
	}
	if _, err := seedPipe.Exec(ctx); err != nil {
		t.Fatalf("seed settlement invocation hashes: %v", err)
	}
	return fixtures
}

func settlementMessageCount(streams []goredis.XStream) int {
	total := 0
	for _, stream := range streams {
		total += len(stream.Messages)
	}
	return total
}

func cleanupRedisSettlementFixtures(
	t *testing.T, ctx context.Context, cli *goredis.Client,
	stream string, fixtures []settlementFixture,
) {
	t.Helper()
	keys := make([]string, 0, len(fixtures))
	ids := make([]string, 0, len(fixtures))
	for _, fixture := range fixtures {
		keys = append(keys, fixture.key)
		ids = append(ids, fixture.id)
	}
	pipe := cli.Pipeline()
	// XACK first so refusal fixtures leave no pending state for the next cell.
	pipe.XAck(ctx, stream, redisSettlementGroup, ids...)
	pipe.XDel(ctx, stream, ids...)
	pipe.Del(ctx, keys...)
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("clean settlement fixtures: %v", err)
	}
}

func measureRedisSettlementRun(
	t *testing.T, ctx context.Context, cli *goredis.Client,
	stream, generation string, scripts redisSettlementScripts,
	profile settlementProfile, variant settlementVariant,
	workload settlementWorkload, fixtures []settlementFixture,
	warmup bool,
) settlementRunResult {
	t.Helper()
	preHashB := settlementHashMemoryBytes(t, ctx, cli, fixtures[0].key)
	statsBefore := snapshotRedis(t, cli)
	runtime.GC()
	var memBefore, memAfter runtime.MemStats
	runtime.ReadMemStats(&memBefore)
	cpuBefore, cpuHave := processCPUSeconds()

	observations, wall := runSettlementWorkload(
		t, ctx, cli, stream, generation, scripts,
		variant, workload, fixtures)

	cpuAfter, cpuOK := processCPUSeconds()
	runtime.ReadMemStats(&memAfter)
	statsAfter := snapshotRedis(t, cli)
	postHashB := settlementHashMemoryBytes(t, ctx, cli, fixtures[0].key)

	requireValidSettlementObservations(
		t, workload.kind, fixtures, observations, variant, profile)
	requireSettledFixtures(t, ctx, cli, stream, fixtures)
	requireEmptySettlementPEL(t, ctx, cli, stream)

	latencies := make([]time.Duration, 0, len(observations))
	for _, observation := range observations {
		latencies = append(latencies, observation.latency)
	}
	p50, p95, p99, mean, latencySD :=
		settlementLatencySummary(latencies)
	cmds := cmdDelta(statsBefore.cmds, statsAfter.cmds)
	delete(cmds, "info")
	clientCPU := -1.0
	if cpuHave && cpuOK {
		clientCPU = cpuAfter - cpuBefore
	}
	return settlementRunResult{
		warmup:       warmup,
		deliveries:   len(fixtures),
		calls:        len(observations),
		wall:         wall,
		p50:          p50,
		p95:          p95,
		p99:          p99,
		mean:         mean,
		latencySD:    latencySD,
		throughput:   float64(len(fixtures)) / wall.Seconds(),
		redisCmds:    cmds,
		redisCPU:     statsAfter.cpuSec - statsBefore.cpuSec,
		redisMemFrom: statsBefore.mem,
		redisMemTo:   statsAfter.mem,
		clientCPU:    clientCPU,
		allocBytes:   memAfter.TotalAlloc - memBefore.TotalAlloc,
		allocs:       memAfter.Mallocs - memBefore.Mallocs,
		preHashB:     preHashB,
		postHashB:    postHashB,
	}
}

func settlementHashMemoryBytes(
	t *testing.T, ctx context.Context, cli *goredis.Client, key string,
) int64 {
	t.Helper()
	bytes, err := cli.MemoryUsage(ctx, key).Result()
	if err != nil {
		t.Fatalf("MEMORY USAGE %s: %v", key, err)
	}
	return bytes
}

func runSettlementWorkload(
	t *testing.T, ctx context.Context, cli *goredis.Client,
	stream, generation string, scripts redisSettlementScripts,
	variant settlementVariant, workload settlementWorkload,
	fixtures []settlementFixture,
) ([]settlementObservation, time.Duration) {
	t.Helper()
	switch workload.kind {
	case settlementSequential:
		return runSettlementSequential(
			ctx, cli, stream, generation, scripts, variant, fixtures)
	case settlementConcurrentIndependent:
		return runSettlementConcurrentIndependent(
			ctx, cli, stream, generation, scripts, variant, fixtures)
	case settlementConcurrentSame:
		return runSettlementConcurrentSame(
			ctx, cli, stream, generation, scripts, variant, fixtures)
	default:
		t.Fatalf("unknown settlement workload %q", workload.name)
		return nil, 0
	}
}

func runSettlementSequential(
	ctx context.Context, cli *goredis.Client,
	stream, generation string, scripts redisSettlementScripts,
	variant settlementVariant, fixtures []settlementFixture,
) ([]settlementObservation, time.Duration) {
	observations := make([]settlementObservation, 0, len(fixtures))
	start := time.Now()
	for _, fixture := range fixtures {
		opStart := time.Now()
		reply, err := executeRedisSettlement(
			ctx, cli, stream, generation, scripts, variant, fixture)
		observations = append(observations, settlementObservation{
			fixtureIndex: fixture.index,
			latency:      time.Since(opStart),
			reply:        reply,
			err:          err,
		})
	}
	return observations, time.Since(start)
}

func runSettlementConcurrentIndependent(
	ctx context.Context, cli *goredis.Client,
	stream, generation string, scripts redisSettlementScripts,
	variant settlementVariant, fixtures []settlementFixture,
) ([]settlementObservation, time.Duration) {
	perWorker := len(fixtures) / redisSettlementIndependentWrk
	perWorkerObservations := make(
		[][]settlementObservation, redisSettlementIndependentWrk)
	startGate := make(chan struct{})
	var wg sync.WaitGroup
	for worker := 0; worker < redisSettlementIndependentWrk; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]settlementObservation, 0, perWorker)
			<-startGate
			base := worker * perWorker
			for i := 0; i < perWorker; i++ {
				fixture := fixtures[base+i]
				opStart := time.Now()
				reply, err := executeRedisSettlement(
					ctx, cli, stream, generation, scripts, variant, fixture)
				local = append(local, settlementObservation{
					fixtureIndex: fixture.index,
					latency:      time.Since(opStart),
					reply:        reply,
					err:          err,
				})
			}
			perWorkerObservations[worker] = local
		}()
	}
	start := time.Now()
	close(startGate)
	wg.Wait()
	wall := time.Since(start)
	observations := make([]settlementObservation, 0, len(fixtures))
	for _, local := range perWorkerObservations {
		observations = append(observations, local...)
	}
	return observations, wall
}

type settlementSameWave struct {
	gate chan struct{}
	done chan settlementObservation
}

func runSettlementConcurrentSame(
	ctx context.Context, cli *goredis.Client,
	stream, generation string, scripts redisSettlementScripts,
	variant settlementVariant, fixtures []settlementFixture,
) ([]settlementObservation, time.Duration) {
	waves := make([]settlementSameWave, len(fixtures))
	for i := range waves {
		waves[i] = settlementSameWave{
			gate: make(chan struct{}),
			done: make(chan settlementObservation, redisSettlementSameWorkers),
		}
	}
	workers := redisSettlementSameWorkers
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for waveIndex, fixture := range fixtures {
				<-waves[waveIndex].gate
				opStart := time.Now()
				reply, err := executeRedisSettlement(
					ctx, cli, stream, generation, scripts, variant, fixture)
				waves[waveIndex].done <- settlementObservation{
					fixtureIndex: fixture.index,
					latency:      time.Since(opStart),
					reply:        reply,
					err:          err,
				}
			}
		}()
	}
	observations := make([]settlementObservation, 0,
		len(fixtures)*redisSettlementSameWorkers)
	start := time.Now()
	for waveIndex := range fixtures {
		close(waves[waveIndex].gate)
		for i := 0; i < redisSettlementSameWorkers; i++ {
			observations = append(observations, <-waves[waveIndex].done)
		}
	}
	wg.Wait()
	return observations, time.Since(start)
}

func executeRedisSettlement(
	ctx context.Context, cli *goredis.Client,
	stream, generation string, scripts redisSettlementScripts,
	variant settlementVariant, fixture settlementFixture,
) (settlementReply, error) {
	keys := []string{
		fixture.key,
		stream,
		redispkg.GroupGenerationKey(stream, redisSettlementGroup),
	}
	args := settlementAckArgs(generation, fixture.id)
	switch variant.kind {
	case settlementBaselineAck:
		return runSettlementScript(ctx, cli, scripts.baseline, keys, args)
	case settlementFullHGetAllLua:
		args = append(args, settlementStringsToAny(fixture.matched)...)
		return runSettlementScript(ctx, cli, scripts.full, keys, args)
	case settlementMetadataHGet:
		args = append(args, redisSettlementMetadataField)
		return runSettlementScript(ctx, cli, scripts.metadata, keys, args)
	case settlementDiscoveryHGetAll:
		fields, err := cli.HGetAll(ctx, fixture.key).Result()
		if err != nil {
			return settlementReply{}, err
		}
		if err := validateRedisSettlementDiscovery(
			fixture.matchedSet, fields, time.Now(),
		); err != nil {
			return settlementReply{}, err
		}
		return runSettlementScript(ctx, cli, scripts.baseline, keys, args)
	default:
		return settlementReply{}, fmt.Errorf(
			"unknown settlement variant %q", variant.name)
	}
}

func settlementAckArgs(generation, msgID string) []any {
	return []any{
		redisSettlementGroup,
		msgID,
		redisSettlementTerminalField,
		redisSettlementRetentionMs,
		redisSettlementConsumer,
		redispkg.AckReceiptField,
		int64(1),
		generation,
	}
}

func settlementStringsToAny(values []string) []any {
	out := make([]any, len(values))
	for i, value := range values {
		out[i] = value
	}
	return out
}

func runSettlementScript(
	ctx context.Context, cli *goredis.Client, script *goredis.Script,
	keys []string, args []any,
) (settlementReply, error) {
	res, err := script.Run(ctx, cli, keys, args...).Slice()
	if err != nil {
		return settlementReply{}, err
	}
	if len(res) < 3 {
		return settlementReply{}, fmt.Errorf(
			"settlement script returned %d elements, want at least 3",
			len(res))
	}
	return settlementReply{
		status:   redispkg.ToInt64(res[0]),
		removed:  redispkg.ToInt64(res[1]),
		retained: redispkg.ToInt64(res[2]),
	}, nil
}

var (
	redisSettlementExhaustedPattern = regexp.MustCompile(
		`^exhausted:([1-9][0-9]*):([0-9a-f]+)$`)
	redisSettlementRunningPattern = regexp.MustCompile(
		`^running:([1-9][0-9]*):([0-9]+):([0-9a-f]+)$`)
	redisSettlementNextAttemptPattern = regexp.MustCompile(
		`^next_attempt_at:([1-9][0-9]*):([0-9]+):([0-9a-f]+)$`)
)

// validateRedisSettlementDiscovery mirrors fullScanPrefix semantics in the Go
// discovery variant: unknown/malformed markers fail closed; canonical active
// markers refuse only while their deadline is in the future; exhausted markers
// must be covered by the supplied matched set, and every supplied match must
// have an observed marker.
func validateRedisSettlementDiscovery(
	matchedSet map[string]struct{}, fields map[string]string, now time.Time,
) error {
	seen := make(map[string]bool, len(matchedSet))
	for invocation := range matchedSet {
		seen[invocation] = false
	}
	nowMs := now.UnixMilli()
	for field, value := range fields {
		if strings.HasPrefix(field, "__") {
			continue
		}
		_, matched := matchedSet[field]
		switch {
		case value == "ok":
			if matched {
				seen[field] = true
			}
		case redisSettlementExhaustedPattern.MatchString(value):
			if !matched {
				return fmt.Errorf(
					"uncovered exhausted marker for %q requires DLQ disposition",
					field)
			}
			seen[field] = true
		default:
			deadline, active, err := parseRedisSettlementActive(value)
			if err != nil {
				return err
			}
			if active {
				if deadline > nowMs {
					return fmt.Errorf(
						"future active marker for %q at %d",
						field, deadline)
				}
				if matched {
					seen[field] = true
				}
				continue
			}
			return fmt.Errorf(
				"malformed or unknown settlement marker for %q: %q",
				field, value)
		}
	}
	for invocation := range matchedSet {
		if !seen[invocation] {
			return fmt.Errorf(
				"matched invocation %q has no observed lifecycle marker",
				invocation)
		}
	}
	return nil
}

func parseRedisSettlementActive(value string) (int64, bool, error) {
	for _, pattern := range []*regexp.Regexp{
		redisSettlementRunningPattern,
		redisSettlementNextAttemptPattern,
	} {
		matches := pattern.FindStringSubmatch(value)
		if matches == nil {
			continue
		}
		deadline, err := strconv.ParseInt(matches[1], 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf(
				"active marker deadline %q is not representable: %w",
				matches[1], err)
		}
		attempt, err := strconv.ParseUint(matches[2], 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf(
				"active marker attempt %q is not representable: %w",
				matches[2], err)
		}
		if attempt < 1 {
			return 0, false, nil
		}
		return deadline, true, nil
	}
	return 0, false, nil
}

func requireValidSettlementObservations(
	t *testing.T, workload settlementWorkloadKind,
	fixtures []settlementFixture, observations []settlementObservation,
	variant settlementVariant, profile settlementProfile,
) {
	t.Helper()
	removedByFixture := make(map[int]int64, len(fixtures))
	seenByFixture := make(map[int]int, len(fixtures))
	for _, observation := range observations {
		if observation.err != nil {
			t.Fatalf("%s card=%d: settlement error: %v",
				variant.name, profile.cardinality, observation.err)
		}
		if observation.reply.status != 0 || observation.reply.retained != 1 {
			t.Fatalf("%s card=%d: reply status=%d removed=%d retained=%d, "+
				"want status=0 retained=1",
				variant.name, profile.cardinality, observation.reply.status,
				observation.reply.removed, observation.reply.retained)
		}
		removedByFixture[observation.fixtureIndex] += observation.reply.removed
		seenByFixture[observation.fixtureIndex]++
	}
	for _, fixture := range fixtures {
		wantCalls := 1
		if workload == settlementConcurrentSame {
			wantCalls = redisSettlementSameWorkers
		}
		if seenByFixture[fixture.index] != wantCalls {
			t.Fatalf("%s card=%d fixture %d: calls=%d, want %d",
				variant.name, profile.cardinality, fixture.index,
				seenByFixture[fixture.index], wantCalls)
		}
		if removedByFixture[fixture.index] != 1 {
			t.Fatalf("%s card=%d fixture %d: removed=%d, want exactly 1",
				variant.name, profile.cardinality, fixture.index,
				removedByFixture[fixture.index])
		}
	}
}

func requireSettledFixtures(
	t *testing.T, ctx context.Context, cli *goredis.Client,
	stream string, fixtures []settlementFixture,
) {
	t.Helper()
	if len(fixtures) == 0 {
		return
	}
	indexes := []int{0, len(fixtures) - 1}
	for i, idx := range indexes {
		if i == 1 && idx == 0 {
			continue
		}
		values, err := cli.HMGet(ctx, fixtures[idx].key,
			redisSettlementTerminalField, redispkg.AckReceiptField).Result()
		if err != nil {
			t.Fatalf("read settled fixture %s: %v", fixtures[idx].key, err)
		}
		if len(values) != 2 || values[0] != "1" || values[1] != "1" {
			t.Fatalf("settled fixture %s = %v, want terminal=1 receipt=1",
				fixtures[idx].key, values)
		}
	}
}

func requireEmptySettlementPEL(
	t *testing.T, ctx context.Context, cli *goredis.Client, stream string,
) {
	t.Helper()
	summary, err := cli.XPending(ctx, stream, redisSettlementGroup).Result()
	if err != nil {
		t.Fatalf("pending after settlement: %v", err)
	}
	if summary.Count != 0 {
		t.Fatalf("pending after settlement = %d, want 0", summary.Count)
	}
}

func requireRefusedFixtures(
	t *testing.T, ctx context.Context, cli *goredis.Client,
	stream string, fixtures []settlementFixture,
) {
	t.Helper()
	for _, fixture := range fixtures {
		values, err := cli.HMGet(ctx, fixture.key,
			redisSettlementTerminalField, redispkg.AckReceiptField).Result()
		if err != nil {
			t.Fatalf("read refused fixture %s: %v", fixture.key, err)
		}
		if len(values) != 2 || values[0] != nil || values[1] != nil {
			t.Fatalf("refused fixture %s = %v, want no terminal or receipt",
				fixture.key, values)
		}
	}
	summary, err := cli.XPending(ctx, stream, redisSettlementGroup).Result()
	if err != nil {
		t.Fatalf("pending after refusal: %v", err)
	}
	if summary.Count != int64(len(fixtures)) {
		t.Fatalf("pending after refusal = %d, want %d",
			summary.Count, len(fixtures))
	}
}

func runRedisSettlementStateFixtures(
	t *testing.T, ctx context.Context, cli *goredis.Client,
	stream, generation string, scripts redisSettlementScripts,
) []settlementStateVariantResult {
	t.Helper()
	scenarios := newSettlementStateScenarios(time.Now())
	results := make([]settlementStateVariantResult, 0,
		len(scenarios)*len(redisSettlementVariants))
	for _, scenario := range scenarios {
		matchedSet := make(map[string]struct{}, len(scenario.matched))
		for _, invocation := range scenario.matched {
			matchedSet[invocation] = struct{}{}
		}
		seedFields := make([]any, 0, 2+len(scenario.fields))
		seedFields = append(seedFields,
			redisSettlementClassification, "1")
		seedFields = append(seedFields, scenario.fields...)
		profile := settlementProfile{
			cardinality:   len(scenario.matched),
			matched:       scenario.matched,
			matchedSet:    matchedSet,
			seedFields:    seedFields,
			metadataValue: scenario.metadataValue,
		}
		for _, variant := range redisSettlementVariants {
			fixtures := provisionRedisSettlementFixtures(
				t, ctx, cli, stream, profile, variant,
				redisSettlementStateDeliveries)
			latencies := make([]time.Duration, 0, len(fixtures))
			observations := make([]settlementObservation, 0,
				len(fixtures))
			for _, fixture := range fixtures {
				opStart := time.Now()
				reply, err := executeRedisSettlement(
					ctx, cli, stream, generation, scripts,
					variant, fixture)
				latencies = append(latencies, time.Since(opStart))
				observations = append(observations, settlementObservation{
					fixtureIndex: fixture.index,
					reply:        reply,
					err:          err,
				})
			}
			expected := scenario.expectSettle(variant.kind)
			observed := validateSettlementStateRun(
				t, scenario, variant, expected, observations,
				fixtures, stream)
			if expected {
				requireSettledFixtures(
					t, ctx, cli, stream, fixtures)
				requireEmptySettlementPEL(t, ctx, cli, stream)
			} else {
				requireRefusedFixtures(
					t, ctx, cli, stream, fixtures)
			}
			p50, _, _, mean, _ := settlementLatencySummary(latencies)
			results = append(results, settlementStateVariantResult{
				scenario:    scenario.name,
				description: scenario.description,
				variant:     variant.name,
				expected:    expectedStateLabel(expected),
				observed:    observed,
				calls:       len(observations),
				p50:         p50,
				mean:        mean,
			})
			cleanupRedisSettlementFixtures(
				t, ctx, cli, stream, fixtures)
		}
	}
	return results
}

func validateSettlementStateRun(
	t *testing.T, scenario settlementStateScenario,
	variant settlementVariant, expectedSettle bool,
	observations []settlementObservation, fixtures []settlementFixture,
	stream string,
) string {
	t.Helper()
	if expectedSettle {
		for _, observation := range observations {
			if observation.err != nil {
				t.Fatalf("state %s/%s: unexpected error: %v",
					scenario.name, variant.name, observation.err)
			}
			if observation.reply.status != 0 ||
				observation.reply.removed != 1 ||
				observation.reply.retained != 1 {
				t.Fatalf("state %s/%s: reply=%+v, want settled removed=1",
					scenario.name, variant.name, observation.reply)
			}
		}
		return "settled"
	}
	refused := 0
	validationRefused := 0
	for _, observation := range observations {
		if variant.kind == settlementDiscoveryHGetAll {
			if observation.err == nil {
				t.Fatalf("state %s/%s: discovery accepted invalid state %+v",
					scenario.name, variant.name, observation.reply)
			}
			validationRefused++
			continue
		}
		if observation.err != nil {
			t.Fatalf("state %s/%s: unexpected error on refusal: %v",
				scenario.name, variant.name, observation.err)
		}
		if observation.reply.status != 5 ||
			observation.reply.removed != 0 ||
			observation.reply.retained != 0 {
			t.Fatalf("state %s/%s: reply=%+v, want refusal status=5",
				scenario.name, variant.name, observation.reply)
		}
		refused++
	}
	if validationRefused > 0 {
		return fmt.Sprintf("refused(validation x%d)", validationRefused)
	}
	return fmt.Sprintf("refused(status=5 x%d)", refused)
}

func expectedStateLabel(settle bool) string {
	if settle {
		return "settle"
	}
	return "refuse"
}

func (scenario settlementStateScenario) expectSettle(
	kind settlementVariantKind,
) bool {
	switch kind {
	case settlementBaselineAck:
		return scenario.expectBaseline
	case settlementFullHGetAllLua:
		return scenario.expectFull
	case settlementDiscoveryHGetAll:
		return scenario.expectDiscovery
	case settlementMetadataHGet:
		return scenario.expectMetadata
	default:
		panic("unknown settlement variant")
	}
}

func newSettlementStateScenarios(now time.Time) []settlementStateScenario {
	exhausted := func(attempt int, token string) string {
		return fmt.Sprintf("exhausted:%d:%s", attempt, token)
	}
	active := func(prefix string, deadline int64, attempt int,
		token string) string {
		return fmt.Sprintf("%s:%d:%d:%s",
			prefix, deadline, attempt, token)
	}
	past := now.Add(-time.Minute).UnixMilli()
	future := now.Add(time.Minute).UnixMilli()
	const tokenA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const tokenB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	const alpha = "alpha/index.run"
	const beta = "beta/index.run"
	const gamma = "gamma/index.run"
	return []settlementStateScenario{
		{
			name:            "completed_all",
			description:     "matched alpha,beta; alpha=ok, beta=ok",
			matched:         []string{alpha, beta},
			fields:          []any{alpha, "ok", beta, "ok"},
			metadataValue:   redisSettlementMetadataClear,
			expectBaseline:  true,
			expectFull:      true,
			expectDiscovery: true,
			expectMetadata:  true,
		},
		{
			name:            "exhausted_single",
			description:     "matched alpha,beta; alpha=ok, beta=exhausted:3:<token>",
			matched:         []string{alpha, beta},
			fields:          []any{alpha, "ok", beta, exhausted(3, tokenB)},
			metadataValue:   redisSettlementMetadataClear,
			expectBaseline:  true,
			expectFull:      true,
			expectDiscovery: true,
			expectMetadata:  true,
		},
		{
			name: "exhausted_multiple",
			description: "matched alpha,beta,gamma; alpha=exhausted:3, " +
				"beta=exhausted:2, gamma=ok",
			matched: []string{alpha, beta, gamma},
			fields: []any{
				alpha, exhausted(3, tokenA),
				beta, exhausted(2, tokenB),
				gamma, "ok",
			},
			metadataValue:   redisSettlementMetadataClear,
			expectBaseline:  true,
			expectFull:      true,
			expectDiscovery: true,
			expectMetadata:  true,
		},
		{
			name: "exhausted_all",
			description: "matched alpha,beta; alpha=exhausted:3, " +
				"beta=exhausted:3",
			matched: []string{alpha, beta},
			fields: []any{
				alpha, exhausted(3, tokenA),
				beta, exhausted(3, tokenB),
			},
			metadataValue:   redisSettlementMetadataClear,
			expectBaseline:  true,
			expectFull:      true,
			expectDiscovery: true,
			expectMetadata:  true,
		},
		{
			name: "elapsed_next_attempt",
			description: "matched alpha,beta; alpha=ok, " +
				"beta=next_attempt_at:<now-60s>:3:<token>",
			matched: []string{alpha, beta},
			fields: []any{
				alpha, "ok",
				beta, active("next_attempt_at", past, 3, tokenB),
			},
			metadataValue:   redisSettlementMetadataClear,
			expectBaseline:  true,
			expectFull:      true,
			expectDiscovery: true,
			expectMetadata:  true,
		},
		{
			name: "elapsed_running",
			description: "matched alpha,beta; alpha=ok, " +
				"beta=running:<now-60s>:2:<token>",
			matched: []string{alpha, beta},
			fields: []any{
				alpha, "ok",
				beta, active("running", past, 2, tokenB),
			},
			metadataValue:   redisSettlementMetadataClear,
			expectBaseline:  true,
			expectFull:      true,
			expectDiscovery: true,
			expectMetadata:  true,
		},
		{
			name: "legacy_missing_metadata",
			description: "matched alpha,beta; valid exhausted hash without " +
				"__bench_settlement_ready",
			matched:         []string{alpha, beta},
			fields:          []any{alpha, "ok", beta, exhausted(3, tokenB)},
			metadataValue:   "",
			expectBaseline:  true,
			expectFull:      true,
			expectDiscovery: true,
			expectMetadata:  false,
		},
		{
			name: "future_running",
			description: "matched alpha,beta; alpha=ok, " +
				"beta=running:<now+60s>:1:<token>",
			matched: []string{alpha, beta},
			fields: []any{
				alpha, "ok",
				beta, active("running", future, 1, tokenB),
			},
			metadataValue:   redisSettlementMetadataBlock,
			expectBaseline:  true,
			expectFull:      false,
			expectDiscovery: false,
			expectMetadata:  false,
		},
		{
			name: "future_next_attempt",
			description: "matched alpha,beta; alpha=ok, " +
				"beta=next_attempt_at:<now+60s>:2:<token>",
			matched: []string{alpha, beta},
			fields: []any{
				alpha, "ok",
				beta, active("next_attempt_at", future, 2, tokenB),
			},
			metadataValue:   redisSettlementMetadataBlock,
			expectBaseline:  true,
			expectFull:      false,
			expectDiscovery: false,
			expectMetadata:  false,
		},
		{
			name: "malformed_marker",
			description: "matched alpha,beta; alpha=ok, beta=corrupt-marker " +
				"(fail-closed settlement policy)",
			matched:         []string{alpha, beta},
			fields:          []any{alpha, "ok", beta, "corrupt-marker"},
			metadataValue:   redisSettlementMetadataBlock,
			expectBaseline:  true,
			expectFull:      false,
			expectDiscovery: false,
			expectMetadata:  false,
		},
		{
			name: "uncovered_exhausted",
			description: "matched beta only; alpha=exhausted:3 outside " +
				"matched set, beta=exhausted:3",
			matched: []string{beta},
			fields: []any{
				alpha, exhausted(3, tokenA),
				beta, exhausted(3, tokenB),
			},
			// Synthetic metadata stays clear: metadata cannot inspect markers
			// and only reflects whatever maintenance wrote.
			metadataValue:   redisSettlementMetadataClear,
			expectBaseline:  true,
			expectFull:      false,
			expectDiscovery: false,
			expectMetadata:  true,
		},
		{
			name:            "missing_matched_marker",
			description:     "matched alpha,beta; only alpha=ok; beta absent",
			matched:         []string{alpha, beta},
			fields:          []any{alpha, "ok"},
			metadataValue:   redisSettlementMetadataClear,
			expectBaseline:  true,
			expectFull:      false,
			expectDiscovery: false,
			expectMetadata:  true,
		},
	}
}

func settlementLatencySummary(
	durations []time.Duration,
) (p50, p95, p99, mean, stddev time.Duration) {
	if len(durations) == 0 {
		return 0, 0, 0, 0, 0
	}
	p50 = settlementQuantile(durations, 0.50)
	p95 = settlementQuantile(durations, 0.95)
	p99 = settlementQuantile(durations, 0.99)
	var sum float64
	for _, d := range durations {
		sum += float64(d)
	}
	meanValue := sum / float64(len(durations))
	var variance float64
	for _, d := range durations {
		delta := float64(d) - meanValue
		variance += delta * delta
	}
	variance /= float64(len(durations))
	return p50, p95, p99, time.Duration(meanValue),
		time.Duration(math.Sqrt(variance))
}

func settlementQuantile(durations []time.Duration, q float64) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i] < sorted[j]
	})
	if len(sorted) == 1 {
		return sorted[0]
	}
	position := q * float64(len(sorted)-1)
	low := int(math.Floor(position))
	high := int(math.Ceil(position))
	if low == high {
		return sorted[low]
	}
	fraction := position - float64(low)
	interpolated := float64(sorted[low]) +
		(float64(sorted[high])-float64(sorted[low]))*fraction
	return time.Duration(interpolated)
}

func finalizeSettlementCell(res settlementCellResult) settlementCellResult {
	measured := make([]settlementRunResult, 0, len(res.runs))
	for _, run := range res.runs {
		if !run.warmup {
			measured = append(measured, run)
		}
	}
	if len(measured) == 0 {
		return res
	}
	p50s := make([]float64, 0, len(measured))
	p95s := make([]float64, 0, len(measured))
	p99s := make([]float64, 0, len(measured))
	means := make([]float64, 0, len(measured))
	throughputs := make([]float64, 0, len(measured))
	serverCPUs := make([]float64, 0, len(measured))
	memFrom := make([]float64, 0, len(measured))
	memDeltas := make([]float64, 0, len(measured))
	allocsPerCall := make([]float64, 0, len(measured))
	bytesPerCall := make([]float64, 0, len(measured))
	preHashBytes := make([]float64, 0, len(measured))
	postHashBytes := make([]float64, 0, len(measured))
	commandTotals := map[string]int64{}
	for _, run := range measured {
		p50s = append(p50s, float64(run.p50))
		p95s = append(p95s, float64(run.p95))
		p99s = append(p99s, float64(run.p99))
		means = append(means, float64(run.mean))
		throughputs = append(throughputs, run.throughput)
		serverCPUs = append(serverCPUs,
			run.redisCPU*1000/float64(run.calls))
		memFrom = append(memFrom, float64(run.redisMemFrom))
		memDeltas = append(memDeltas,
			float64(run.redisMemTo-run.redisMemFrom)/float64(run.calls))
		allocsPerCall = append(allocsPerCall,
			float64(run.allocs)/float64(run.calls))
		bytesPerCall = append(bytesPerCall,
			float64(run.allocBytes)/float64(run.calls))
		preHashBytes = append(preHashBytes, float64(run.preHashB))
		postHashBytes = append(postHashBytes, float64(run.postHashB))
		res.callCount += run.calls
		res.deliveryCount += run.deliveries
		for name, count := range run.redisCmds {
			commandTotals[name] += count
		}
	}
	res.medP50 = time.Duration(median(p50s))
	res.medP95 = time.Duration(median(p95s))
	res.medP99 = time.Duration(median(p99s))
	res.medMean = time.Duration(median(means))
	res.p50SD = time.Duration(sampleStdDev(p50s))
	res.p95SD = time.Duration(sampleStdDev(p95s))
	res.p99SD = time.Duration(sampleStdDev(p99s))
	res.meanSD = time.Duration(sampleStdDev(means))
	res.medThroughput = median(throughputs)
	res.medRedisCPUMs = median(serverCPUs)
	res.medMemFrom = int64(median(memFrom))
	res.medMemDelta = median(memDeltas)
	res.medAllocs = median(allocsPerCall)
	res.medAllocBytes = median(bytesPerCall)
	res.medPreHashB = int64(median(preHashBytes))
	res.medPostHashB = int64(median(postHashBytes))
	res.commandsPerCall = make(map[string]float64, len(commandTotals))
	for name, count := range commandTotals {
		res.commandsPerCall[name] =
			float64(count) / float64(res.callCount)
	}
	return res
}

func sampleStdDev(values []float64) float64 {
	if len(values) < 2 {
		return 0
	}
	var sum float64
	for _, value := range values {
		sum += value
	}
	mean := sum / float64(len(values))
	var squares float64
	for _, value := range values {
		delta := value - mean
		squares += delta * delta
	}
	return math.Sqrt(squares / float64(len(values)-1))
}

func redisSettlementEnvironment(
	t *testing.T, ctx context.Context, cli *goredis.Client,
) string {
	t.Helper()
	serverInfo, err := cli.Info(ctx, "server").Result()
	if err != nil {
		t.Fatalf("INFO server: %v", err)
	}
	version, _ := infoValue(serverInfo, "redis_version")
	osName, _ := infoValue(serverInfo, "os")
	arch, _ := infoValue(serverInfo, "arch_bits")
	return fmt.Sprintf(
		"endpoint=%s redis=%s os=%s arch_bits=%s go=%s %s/%s cpus=%d "+
			"go_maxprocs=%d",
		cli.Options().Addr, version, osName, arch,
		runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(),
		runtime.GOMAXPROCS(0))
}

func formatSettlementCommandsPerCall(cmds map[string]float64) string {
	if len(cmds) == 0 {
		return "n/a"
	}
	names := make([]string, 0, len(cmds))
	for name := range cmds {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		parts = append(parts, name+"="+
			strconv.FormatFloat(cmds[name], 'f', 2, 64))
	}
	return strings.Join(parts, " ")
}
