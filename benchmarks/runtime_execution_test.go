//go:build benchmark

package benchmarks

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync/atomic"
	"testing"
	"time"
)

type runtimeRunBatch struct {
	ids            []string
	payloadStrings []string
	payloadBytes   [][]byte
}

func prepareRuntimeRunBatch(runSeq *atomic.Int64, size int) runtimeRunBatch {
	runToken := fmt.Sprintf("run%06d", runSeq.Add(1))
	batch := runtimeRunBatch{
		ids:            make([]string, size),
		payloadStrings: make([]string, size),
		payloadBytes:   make([][]byte, size),
	}
	for i := 0; i < size; i++ {
		id := fmt.Sprintf("%s-%06d", runToken, i)
		batch.ids[i] = id
		payload := fmt.Sprintf(
			`{"recordType":"INSERT","tableName":"users","newImage":{"email":"%s@example.com","eventId":"%s"}}`,
			id, id)
		batch.payloadStrings[i] = payload
		batch.payloadBytes[i] = []byte(payload)
	}
	return batch
}

func newRuntimeRunResult(
	h *runtimeBrokerHarness, size, run int,
) runtimeRunResult {
	return runtimeRunResult{
		broker: h.broker, scenario: h.scenario.name, size: size,
		run: run, workers: h.scenario.workers,
		handlersPerEv: len(h.scenario.tags),
		workerCPU:     -1, workerRSSPeak: -1,
		brokerCPU: -1, brokerCPUMax: -1, brokerMemPeak: -1,
		appCPU: -1, appMemPeak: -1, appContainers: -1,
		unresolved: -1, correctness: "FAIL",
	}
}

type runtimeResourcePhase struct {
	measured     bool
	sampler      *runtimeResourceSampler
	startProc    runtimeProcSample
	startApp     map[string]appContainerStat
	appErr       error
	redisBefore  redisServerInfo
	natsBefore   varzSample
	natsBeforeOK bool
	procOK       bool
	appOK        bool
}

func beginRuntimeResourcePhase(
	t *testing.T, h *runtimeBrokerHarness, warmup bool,
) *runtimeResourcePhase {
	phase := &runtimeResourcePhase{}
	if warmup {
		return phase
	}
	phase.measured = true
	phase.startProc = runtimeWorkersProc(h.workers)
	phase.procOK = phase.startProc.ok

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	startApp, appErr := snapshotAppContainers(ctx, h.env.docker, h.nodeIDs)
	cancel()
	phase.startApp = startApp
	phase.appOK = appErr == nil
	phase.appErr = appErr

	switch h.broker {
	case "redis":
		phase.redisBefore = snapshotRedis(t, h.redis)
	case "nats":
		if h.natsProbe != nil {
			phase.natsBefore, phase.natsBeforeOK = h.natsProbe.fetch()
		}
	}
	phase.sampler = newRuntimeResourceSampler(
		h.env, h.workers, h.nodeIDs, h.broker, h.redis, h.natsProbe,
		phase.procOK, phase.appOK,
	)
	if phase.procOK {
		phase.sampler.recordWorkerRSS(phase.startProc.rssBytes)
	}
	if phase.appOK {
		phase.sampler.applyAppSnapshot(phase.startApp)
	}
	switch h.broker {
	case "redis":
		phase.sampler.recordBrokerMem(phase.redisBefore.mem)
	case "nats":
		if phase.natsBeforeOK {
			phase.sampler.recordBrokerSample(
				phase.natsBefore.memBytes, phase.natsBefore.cpuPercent)
		}
	}
	phase.sampler.start()
	return phase
}

func (p *runtimeResourcePhase) stop() {
	if p.sampler != nil {
		p.sampler.stop()
	}
}

func (p *runtimeResourcePhase) finish(
	t *testing.T, h *runtimeBrokerHarness, result *runtimeRunResult,
) []string {
	if !p.measured {
		return nil
	}
	var notes []string
	if !p.procOK {
		notes = append(notes, "Relay CPU/RSS n/a: /proc process metrics unavailable")
	}
	if !p.appOK {
		notes = append(notes, "app container CPU/memory n/a: "+p.appErr.Error())
	}

	endProc := runtimeWorkersProc(h.workers)
	if p.startProc.ok && endProc.ok && endProc.cpuSeconds >= p.startProc.cpuSeconds {
		result.workerCPU = endProc.cpuSeconds - p.startProc.cpuSeconds
		peak := p.startProc.rssBytes
		if endProc.rssBytes > peak {
			peak = endProc.rssBytes
		}
		if p.sampler != nil {
			workerPeak, _, _, _ := p.sampler.values()
			if workerPeak > peak {
				peak = workerPeak
			}
		}
		result.workerRSSPeak = peak
	} else if p.procOK {
		notes = append(notes, "Relay CPU/RSS n/a: /proc sampling failed during run")
	}

	if p.appOK {
		endCtx, endCancel := context.WithTimeout(context.Background(), 15*time.Second)
		endApp, endErr := snapshotAppContainers(endCtx, h.env.docker, h.nodeIDs)
		endCancel()
		if endErr == nil {
			p.sampler.applyAppSnapshot(endApp)
			cpu, mem, containers, ok := p.sampler.appResources(p.startApp)
			if ok {
				result.appCPU = cpu
				result.appMemPeak = mem
				result.appContainers = containers
			}
		} else {
			notes = append(notes, "app container CPU/memory n/a: "+endErr.Error())
		}
	}

	switch h.broker {
	case "redis":
		after := snapshotRedis(t, h.redis)
		result.brokerCPU = after.cpuSec - p.redisBefore.cpuSec
		p.sampler.recordBrokerMem(after.mem)
		_, brokerMem, _, _ := p.sampler.values()
		result.brokerMemPeak = brokerMem
	case "nats":
		natsAfter, natsAfterOK := varzSample{}, false
		if h.natsProbe != nil {
			natsAfter, natsAfterOK = h.natsProbe.fetch()
		}
		if natsAfterOK {
			p.sampler.recordBrokerSample(natsAfter.memBytes, natsAfter.cpuPercent)
		}
		_, brokerMem, brokerCPU, samples := p.sampler.values()
		if samples > 0 {
			result.brokerCPUMax = brokerCPU
			result.brokerMemPeak = brokerMem
		} else {
			notes = append(notes, "NATS /varz unreachable; broker CPU%/memory n/a")
		}
	}
	return notes
}

func publishRuntimeRun(
	t *testing.T, h *runtimeBrokerHarness, sink *runtimeCallbackSink,
	batch runtimeRunBatch, size int,
) (time.Time, time.Duration, error) {
	publishCtx, publishCancel := context.WithTimeout(
		t.Context(), runtimePhaseTimeout(size))
	phaseStart := time.Now()
	err := h.publishBatch(publishCtx, sink, batch.ids,
		batch.payloadStrings, batch.payloadBytes)
	publishCancel()
	return phaseStart, time.Since(phaseStart), err
}

type runtimeObservedRun struct {
	summary         runtimeCallbackSummary
	callbackEnd     time.Time
	status          runtimeSettlementStatus
	confirmTime     time.Time
	callbackWaitErr error
	settleErr       error
}

func waitRuntimeRunPhases(
	h *runtimeBrokerHarness, sink *runtimeCallbackSink, size int,
) runtimeObservedRun {
	callbackWaitErr := waitRuntimeCallbacks(
		sink, h.workers, runtimePhaseTimeout(size))
	summary := sink.summary()
	callbackEnd := summary.lastCompletion
	if callbackEnd.IsZero() {
		callbackEnd = time.Now()
	}
	settleTimeout := runtimeSettleWait
	if callbackWaitErr != nil {
		settleTimeout = 30 * time.Second
	}
	status, confirmTime, settleErr := h.waitSettlement(settleTimeout)
	return runtimeObservedRun{
		summary: summary, callbackEnd: callbackEnd,
		status: status, confirmTime: confirmTime,
		callbackWaitErr: callbackWaitErr, settleErr: settleErr,
	}
}

func recordRuntimeRunTimings(
	result *runtimeRunResult, size, handlers int,
	phaseStart time.Time, publishDur time.Duration, observed runtimeObservedRun,
) {
	execDur := observed.callbackEnd.Sub(phaseStart)
	if execDur < 0 {
		execDur = 0
	}
	settleDur := observed.confirmTime.Sub(observed.callbackEnd)
	if settleDur < 0 {
		settleDur = 0
	}
	totalDur := observed.confirmTime.Sub(phaseStart)
	if totalDur < 0 {
		totalDur = 0
	}
	result.publishDur = publishDur
	result.execDur = execDur
	result.settleDur = settleDur
	result.totalDur = totalDur
	result.pubRate = rate(size, publishDur)
	result.invRate = rate(size*handlers, execDur)
	result.settledRate = rate(size, totalDur)
	result.completedEv = observed.summary.completedEvents
	result.completedInv = observed.summary.acceptedCallbacks
	result.unresolved = observed.status.unresolved
	result.settlementText = observed.status.detail

	latencies := append([]time.Duration(nil), observed.summary.latencies...)
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	result.eventP50 = runtimeDurationPercentile(latencies, 0.50)
	result.eventP95 = runtimeDurationPercentile(latencies, 0.95)
	result.eventP99 = runtimeDurationPercentile(latencies, 0.99)

	handlerDurations := append([]float64(nil),
		observed.summary.handlerDurationsMs...)
	sort.Float64s(handlerDurations)
	result.handlerP50Ms = runtimeFloatPercentile(handlerDurations, 0.50)
	result.handlerP95Ms = runtimeFloatPercentile(handlerDurations, 0.95)
}

func verifyRuntimeRunMetrics(
	h *runtimeBrokerHarness, metricsBefore, metricsAfter map[string]promSnapshot,
	size int, warmup bool, result *runtimeRunResult,
) []error {
	delta := runtimeMetricsDelta(
		metricsBefore, metricsAfter, h.appName, h.scenario.tags, h.workers)
	result.failedInv = delta.failedInvocations
	if delta.handlerDurationCount > 0 {
		result.handlerMeanMs = delta.handlerDurationSum /
			float64(delta.handlerDurationCount) * 1000.0
	}
	return verifyRuntimeMetrics(
		delta, size, h.scenario.tags, h.workers, !warmup)
}

func verifyRuntimeRunDLQ(h *runtimeBrokerHarness) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var rows int64
	if err := h.db.QueryRowContext(ctx, `SELECT count(*) FROM dlq`).Scan(&rows); err != nil {
		return fmt.Errorf("count DLQ rows: %w", err)
	}
	if rows != 0 {
		return fmt.Errorf("DLQ rows = %d, want 0", rows)
	}
	return nil
}

func executeRuntimeRun(
	t *testing.T, h *runtimeBrokerHarness, runSeq *atomic.Int64,
	size, run int, warmup bool,
) (runtimeRunResult, error) {
	t.Helper()
	result := newRuntimeRunResult(h, size, run)
	batch := prepareRuntimeRunBatch(runSeq, size)

	sink := newRuntimeCallbackSink(size, h.scenario.tags)
	h.callbacks.setSink(sink)
	defer h.callbacks.setSink(nil)

	metricsBefore, err := scrapeRuntimeMetrics(h.workers)
	if err != nil {
		return result, fmt.Errorf("scrape metrics before run: %w", err)
	}

	resources := beginRuntimeResourcePhase(t, h, warmup)
	phaseStart, publishDur, publishErr := publishRuntimeRun(
		t, h, sink, batch, size)
	if publishErr != nil {
		resources.stop()
		return result, publishErr
	}
	observed := waitRuntimeRunPhases(h, sink, size)
	resources.stop()

	metricsAfter, metricsErr := scrapeRuntimeMetrics(h.workers)
	recordRuntimeRunTimings(&result, size, len(h.scenario.tags),
		phaseStart, publishDur, observed)

	var errs []error
	if metricsErr != nil {
		errs = append(errs, fmt.Errorf("scrape metrics after run: %w", metricsErr))
	}
	if observed.callbackWaitErr != nil {
		errs = append(errs, observed.callbackWaitErr)
	}
	if verifyErr := verifyRuntimeCallbacks(observed.summary); verifyErr != nil {
		errs = append(errs, verifyErr)
	}
	if observed.settleErr != nil {
		errs = append(errs, observed.settleErr)
	}
	if metricsErr == nil {
		errs = append(errs, verifyRuntimeRunMetrics(
			h, metricsBefore, metricsAfter, size, warmup, &result)...)
	}
	if err := verifyRuntimeRunDLQ(h); err != nil {
		errs = append(errs, err)
	}
	result.notes = resources.finish(t, h, &result)
	if len(errs) > 0 {
		result.correctness = "FAIL"
		return result, errors.Join(errs...)
	}
	result.correctness = "OK"
	return result, nil
}

func runtimeDurationPercentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func runtimeFloatPercentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
