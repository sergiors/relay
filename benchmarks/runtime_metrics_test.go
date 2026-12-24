//go:build benchmark

package benchmarks

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

type promSample struct {
	name   string
	labels map[string]string
	value  float64
}

type promSnapshot []promSample

func scrapeRuntimeMetrics(workers []*runtimeWorker) (map[string]promSnapshot, error) {
	client := &http.Client{Timeout: 5 * time.Second}
	out := make(map[string]promSnapshot, len(workers))
	for _, w := range workers {
		resp, err := client.Get(w.metricsURL)
		if err != nil {
			return nil, fmt.Errorf("GET %s: %w", w.metricsURL, err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		closeErr := resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("GET %s: status %d", w.metricsURL, resp.StatusCode)
		}
		if readErr != nil {
			return nil, fmt.Errorf("read %s: %w", w.metricsURL, readErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("close %s: %w", w.metricsURL, closeErr)
		}
		out[w.nodeID] = parsePrometheus(string(body))
	}
	return out, nil
}

func parsePrometheus(body string) promSnapshot {
	var samples promSnapshot
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		metric := fields[0]
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		name := metric
		labels := map[string]string{}
		if idx := strings.IndexByte(metric, '{'); idx >= 0 {
			end := strings.LastIndexByte(metric, '}')
			if end <= idx {
				continue
			}
			name = metric[:idx]
			labels = parsePromLabels(metric[idx+1 : end])
		}
		samples = append(samples, promSample{name: name, labels: labels, value: value})
	}
	return samples
}

func parsePromLabels(raw string) map[string]string {
	labels := make(map[string]string)
	for len(raw) > 0 {
		eq := strings.IndexByte(raw, '=')
		if eq < 0 {
			break
		}
		key := strings.TrimSpace(raw[:eq])
		raw = raw[eq+1:]
		if len(raw) == 0 || raw[0] != '"' {
			break
		}
		raw = raw[1:]
		var value strings.Builder
		escaped := false
		consumed := 0
		for i, r := range raw {
			consumed = i + 1
			if escaped {
				value.WriteRune(r)
				escaped = false
				continue
			}
			if r == '\\' {
				escaped = true
				continue
			}
			if r == '"' {
				break
			}
			value.WriteRune(r)
		}
		labels[key] = value.String()
		raw = raw[consumed:]
		if len(raw) > 0 && raw[0] == ',' {
			raw = raw[1:]
		} else {
			break
		}
	}
	return labels
}

func sumProm(samples promSnapshot, name string, match func(map[string]string) bool) float64 {
	var total float64
	for _, s := range samples {
		if s.name != name {
			continue
		}
		if match != nil && !match(s.labels) {
			continue
		}
		total += s.value
	}
	return total
}

func sumPromAcross(snapshots map[string]promSnapshot, name string, match func(map[string]string) bool) float64 {
	var total float64
	for _, snap := range snapshots {
		total += sumProm(snap, name, match)
	}
	return total
}

type runtimeHandlerExpectation struct {
	app     string
	handler string
}

func (e runtimeHandlerExpectation) key() string {
	return e.app + "/" + e.handler
}

type runtimeMetricsVerification struct {
	successByIdentity    map[string]int64
	failedInvocations    int64
	completedInvocations int64
	handlerDurationSum   float64
	handlerDurationCount int64
	redisMessageReclaims int64
	handlerRetries       int64
	dlqEntries           int64
	eventsReceived       int64
	eventsMatched        int64
	eventsUnmatched      int64
	perWorkerSuccess     map[string]int64
}

func runtimeMetricsDelta(
	before, after map[string]promSnapshot,
	expected []runtimeHandlerExpectation, workers []*runtimeWorker,
) runtimeMetricsVerification {
	appSet := make(map[string]bool)
	for _, exp := range expected {
		appSet[exp.app] = true
	}
	matchOutcome := func(outcome string) func(map[string]string) bool {
		return func(labels map[string]string) bool {
			return appSet[labels["app"]] && labels["outcome"] == outcome
		}
	}
	matchApp := func(labels map[string]string) bool {
		return appSet[labels["app"]]
	}
	out := runtimeMetricsVerification{
		successByIdentity: make(map[string]int64),
		perWorkerSuccess:  make(map[string]int64),
	}
	beforeAll := func(name string, match func(map[string]string) bool) float64 {
		return sumPromAcross(before, name, match)
	}
	afterAll := func(name string, match func(map[string]string) bool) float64 {
		return sumPromAcross(after, name, match)
	}
	for _, exp := range expected {
		identityMatch := func(labels map[string]string) bool {
			return labels["app"] == exp.app &&
				labels["outcome"] == "success" &&
				labels["handler"] == exp.handler
		}
		out.successByIdentity[exp.key()] = int64(math.Round(
			afterAll("relay_handler_invocations_total", identityMatch) -
				beforeAll("relay_handler_invocations_total", identityMatch)))
	}
	failMatch := matchOutcome("failure")
	out.failedInvocations = int64(math.Round(
		afterAll("relay_handler_invocations_total", failMatch) -
			beforeAll("relay_handler_invocations_total", failMatch)))
	successMatch := matchOutcome("success")
	out.completedInvocations = int64(math.Round(
		afterAll("relay_handler_invocations_total", successMatch) -
			beforeAll("relay_handler_invocations_total", successMatch)))
	out.handlerDurationSum =
		afterAll("relay_handler_duration_seconds_sum", matchApp) -
			beforeAll("relay_handler_duration_seconds_sum", matchApp)
	out.handlerDurationCount = int64(math.Round(
		afterAll("relay_handler_duration_seconds_count", matchApp) -
			beforeAll("relay_handler_duration_seconds_count", matchApp)))
	out.redisMessageReclaims = int64(math.Round(
		afterAll("relay_retries_total", nil) -
			beforeAll("relay_retries_total", nil)))
	out.handlerRetries = int64(math.Round(
		afterAll("relay_function_retries_total", matchApp) -
			beforeAll("relay_function_retries_total", matchApp)))
	out.dlqEntries = int64(math.Round(
		afterAll("relay_dlq_entries_total", nil) - beforeAll("relay_dlq_entries_total", nil)))
	out.eventsReceived = int64(math.Round(
		afterAll("relay_events_received_total", nil) -
			beforeAll("relay_events_received_total", nil)))
	out.eventsMatched = int64(math.Round(
		afterAll("relay_events_matched_total", nil) -
			beforeAll("relay_events_matched_total", nil)))
	out.eventsUnmatched = int64(math.Round(
		afterAll("relay_events_unmatched_total", nil) -
			beforeAll("relay_events_unmatched_total", nil)))
	for _, w := range workers {
		beforeSnap := before[w.nodeID]
		afterSnap := after[w.nodeID]
		success := sumProm(afterSnap, "relay_handler_invocations_total", successMatch) -
			sumProm(beforeSnap, "relay_handler_invocations_total", successMatch)
		out.perWorkerSuccess[w.nodeID] = int64(math.Round(success))
	}
	return out
}

func TestRuntimeMetricsDeltaSeparatesReclaimsAndHandlerRetries(t *testing.T) {
	workers := []*runtimeWorker{{nodeID: "node-1"}, {nodeID: "node-2"}}
	expected := []runtimeHandlerExpectation{
		{app: "app-a", handler: "handler.main"},
	}
	before := map[string]promSnapshot{
		"node-1": {
			{name: "relay_retries_total", value: 40},
			{name: "relay_function_retries_total",
				labels: map[string]string{"app": "app-a"}, value: 5},
			{name: "relay_function_retries_total",
				labels: map[string]string{"app": "other"}, value: 100},
		},
		"node-2": {},
	}
	after := map[string]promSnapshot{
		"node-1": {
			{name: "relay_retries_total", value: 540},
			{name: "relay_function_retries_total",
				labels: map[string]string{"app": "app-a"}, value: 7},
			{name: "relay_function_retries_total",
				labels: map[string]string{"app": "other"}, value: 200},
		},
		"node-2": {
			{name: "relay_retries_total", value: 20},
		},
	}
	delta := runtimeMetricsDelta(before, after, expected, workers)
	if delta.redisMessageReclaims != 520 {
		t.Fatalf("redis message reclaims = %d, want 520",
			delta.redisMessageReclaims)
	}
	if delta.handlerRetries != 2 {
		t.Fatalf("handler retries = %d, want 2 (only matching app)",
			delta.handlerRetries)
	}
}

func TestRuntimeMetricsValidationReportsReclaimsWithoutFailing(t *testing.T) {
	workers := []*runtimeWorker{{nodeID: "node-1"}}
	expected := []runtimeHandlerExpectation{
		{app: "app-a", handler: "handler.main"},
	}
	delta := runtimeMetricsVerification{
		successByIdentity:    map[string]int64{"app-a/handler.main": 2},
		failedInvocations:    0,
		completedInvocations: 2,
		handlerDurationCount: 2,
		redisMessageReclaims: 500,
		handlerRetries:       0,
		dlqEntries:           0,
		eventsReceived:       2,
		eventsMatched:        2,
		eventsUnmatched:      0,
		perWorkerSuccess:     map[string]int64{"node-1": 2},
	}
	if errs := verifyRuntimeMetrics(delta, 2, expected, workers, true); len(errs) != 0 {
		t.Fatalf("nonzero Redis message reclaims failed correctness: %v", errs)
	}
	delta.handlerRetries = 1
	errs := verifyRuntimeMetrics(delta, 2, expected, workers, true)
	if len(errs) != 1 ||
		!strings.Contains(errs[0].Error(), "handler retries = 1, want 0") {
		t.Fatalf("handler retry errors = %v, want one handler-retry error", errs)
	}
}

func verifyRuntimeMetrics(
	delta runtimeMetricsVerification, size int,
	expected []runtimeHandlerExpectation, workers []*runtimeWorker,
	requireAllWorkers bool,
) []error {
	var errs []error
	expectedInvocations := int64(size * len(expected))
	expectedPerHandler := int64(size)
	for _, exp := range expected {
		if got := delta.successByIdentity[exp.key()]; got != expectedPerHandler {
			errs = append(errs, fmt.Errorf(
				"handler %s success = %d, want %d",
				exp.key(), got, expectedPerHandler))
		}
	}
	if delta.completedInvocations != expectedInvocations {
		errs = append(errs, fmt.Errorf("completed invocations = %d, want %d",
			delta.completedInvocations, expectedInvocations))
	}
	if delta.failedInvocations != 0 {
		errs = append(errs, fmt.Errorf("failed invocations = %d, want 0",
			delta.failedInvocations))
	}
	if delta.handlerDurationCount != expectedInvocations {
		errs = append(errs, fmt.Errorf("handler duration observations = %d, want %d",
			delta.handlerDurationCount, expectedInvocations))
	}
	// Redis message reclaims (relay_retries_total) count at-least-once
	// redeliveries, not handler retries; they are reported but never fail
	// correctness alone.
	if delta.handlerRetries != 0 {
		errs = append(errs, fmt.Errorf("handler retries = %d, want 0",
			delta.handlerRetries))
	}
	if delta.dlqEntries != 0 {
		errs = append(errs, fmt.Errorf("DLQ entries = %d, want 0", delta.dlqEntries))
	}
	if delta.eventsReceived != int64(size) {
		errs = append(errs, fmt.Errorf("events received = %d, want %d",
			delta.eventsReceived, size))
	}
	if delta.eventsMatched != int64(size) {
		errs = append(errs, fmt.Errorf("events matched = %d, want %d",
			delta.eventsMatched, size))
	}
	if delta.eventsUnmatched != 0 {
		errs = append(errs, fmt.Errorf("events unmatched = %d, want 0",
			delta.eventsUnmatched))
	}
	if requireAllWorkers {
		for _, w := range workers {
			if delta.perWorkerSuccess[w.nodeID] == 0 {
				errs = append(errs, fmt.Errorf("worker %s handled no invocations",
					w.nodeID))
			}
		}
	}
	return errs
}
