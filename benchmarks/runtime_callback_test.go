//go:build benchmark

package benchmarks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"
)

type runtimeCallbackBody struct {
	App         string  `json:"app"`
	EventID     string  `json:"eventId"`
	Handler     string  `json:"handler"`
	WorkMs      float64 `json:"workMs"`
	StartedAtMs float64 `json:"startedAtMs"`
	EndedAtMs   float64 `json:"endedAtMs"`
}

type runtimeCallbackIdentity struct {
	app     string
	handler string
}

func (id runtimeCallbackIdentity) key() string {
	return id.app + "/" + id.handler
}

type runtimeInvocationInterval struct {
	eventID  string
	identity string
	startMs  float64
	endMs    float64
}

type runtimeCallbackServer struct {
	callbackURL string
	mu          sync.RWMutex
	sink        *runtimeCallbackSink
	owners      map[string]*runtimeCallbackSink
	server      *http.Server
}

func newRuntimeCallbackServer(t *testing.T) *runtimeCallbackServer {
	t.Helper()
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("listen for handler callback: %v", err)
	}
	host := runtimeContainerReachableHost(t)
	port := listener.Addr().(*net.TCPAddr).Port
	base := "http://" + net.JoinHostPort(host, strconv.Itoa(port))
	c := &runtimeCallbackServer{
		callbackURL: base + "/callback",
	}
	t.Logf("handler callback URL: %s", c.callbackURL)
	c.server = &http.Server{
		Handler:           http.HandlerFunc(c.handle),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() { _ = c.server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = c.server.Shutdown(ctx)
	})
	return c
}

func (c *runtimeCallbackServer) handle(w http.ResponseWriter, r *http.Request) {
	arrival := time.Now()
	var body runtimeCallbackBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&body); err != nil {
		http.Error(w, "decode", http.StatusBadRequest)
		return
	}
	c.mu.RLock()
	sink := c.owners[body.EventID]
	if sink == nil {
		sink = c.sink
	}
	c.mu.RUnlock()
	if sink != nil {
		sink.record(arrival, body)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *runtimeCallbackServer) registerEvent(
	eventID string, sink *runtimeCallbackSink,
) {
	c.mu.Lock()
	if c.owners == nil {
		c.owners = make(map[string]*runtimeCallbackSink)
	}
	if _, exists := c.owners[eventID]; !exists {
		c.owners[eventID] = sink
	}
	c.mu.Unlock()
}

func (c *runtimeCallbackServer) setSink(sink *runtimeCallbackSink) {
	c.mu.Lock()
	previous := c.sink
	c.sink = sink
	if sink != nil {
		for _, eventID := range sink.attach(c) {
			if c.owners == nil {
				c.owners = make(map[string]*runtimeCallbackSink)
			}
			if _, exists := c.owners[eventID]; !exists {
				c.owners[eventID] = sink
			}
		}
	}
	if previous != nil && previous != sink {
		previous.retire()
	}
	c.mu.Unlock()
}

func runtimeContainerReachableHost(t *testing.T) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatalf("list interface addresses: %v", err)
	}
	for _, addr := range addrs {
		ipnet, ok := addr.(*net.IPNet)
		if !ok || ipnet.IP.IsLoopback() {
			continue
		}
		if ip4 := ipnet.IP.To4(); ip4 != nil {
			return ip4.String()
		}
	}
	t.Fatal("no non-loopback IPv4 interface is available for the handler callback")
	return ""
}

type runtimeCallbackEventState struct {
	publishTime time.Time
	seen        map[string]bool
	order       []string
}

type runtimeCallbackSink struct {
	mu                 sync.Mutex
	expectedEvents     int
	expectedIdentities []runtimeCallbackIdentity
	expectedOrder      []string
	expectedByKey      map[string]bool
	events             map[string]*runtimeCallbackEventState
	owner              *runtimeCallbackServer
	retired            bool

	stats runtimeCallbackStats
	late  runtimeCallbackStats
}

type runtimeCallbackStats struct {
	totalCallbacks     int
	acceptedCallbacks  int
	completedEvents    int
	duplicates         int
	unknownEvents      int
	unexpectedHandlers int
	orderDeviations    int
	latencies          []time.Duration
	handlerDurationsMs []float64
	intervals          []runtimeInvocationInterval
	lastCompletion     time.Time
}

func newRuntimeCallbackSink(
	size int, expected []runtimeCallbackIdentity,
) *runtimeCallbackSink {
	set := make(map[string]bool, len(expected))
	order := make([]string, 0, len(expected))
	for _, identity := range expected {
		key := identity.key()
		set[key] = true
		order = append(order, key)
	}
	return &runtimeCallbackSink{
		expectedEvents:     size,
		expectedIdentities: append([]runtimeCallbackIdentity(nil), expected...),
		expectedOrder:      order,
		expectedByKey:      set,
		events:             make(map[string]*runtimeCallbackEventState, size),
	}
}

func (s *runtimeCallbackSink) attach(
	server *runtimeCallbackServer,
) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.owner = server
	events := make([]string, 0, len(s.events))
	for eventID := range s.events {
		events = append(events, eventID)
	}
	return events
}

func (s *runtimeCallbackSink) retire() {
	s.mu.Lock()
	s.retired = true
	s.mu.Unlock()
}

func (s *runtimeCallbackSink) markPublish(eventID string) {
	s.mu.Lock()
	s.events[eventID] = &runtimeCallbackEventState{
		publishTime: time.Now(),
		seen:        make(map[string]bool, len(s.expectedIdentities)),
	}
	owner := s.owner
	s.mu.Unlock()
	if owner != nil {
		owner.registerEvent(eventID, s)
	}
}

func (s *runtimeCallbackSink) record(arrival time.Time, body runtimeCallbackBody) {
	s.mu.Lock()
	defer s.mu.Unlock()
	target := &s.stats
	if s.retired {
		target = &s.late
	}
	target.totalCallbacks++
	state, ok := s.events[body.EventID]
	if !ok {
		target.unknownEvents++
		return
	}
	identity := runtimeCallbackIdentity{app: body.App, handler: body.Handler}
	key := identity.key()
	if !s.expectedByKey[key] {
		target.unexpectedHandlers++
		return
	}
	if state.seen[key] {
		target.duplicates++
		return
	}
	state.seen[key] = true
	state.order = append(state.order, key)
	target.acceptedCallbacks++
	if !math.IsNaN(body.WorkMs) && !math.IsInf(body.WorkMs, 0) {
		target.handlerDurationsMs = append(target.handlerDurationsMs, body.WorkMs)
	}
	target.intervals = append(target.intervals, runtimeCallbackInterval(
		body.EventID, key, state.publishTime, arrival, body))
	if len(state.seen) == len(s.expectedByKey) {
		target.completedEvents++
		if len(state.order) == len(s.expectedOrder) {
			for i, want := range s.expectedOrder {
				if state.order[i] != want {
					target.orderDeviations++
					break
				}
			}
		}
		if arrival.After(target.lastCompletion) {
			target.lastCompletion = arrival
		}
		latency := arrival.Sub(state.publishTime)
		if latency < 0 {
			latency = 0
		}
		target.latencies = append(target.latencies, latency)
	}
}

func runtimeCallbackInterval(
	eventID, identity string, publishTime, arrival time.Time,
	body runtimeCallbackBody,
) runtimeInvocationInterval {
	const clockToleranceMs = 2000.0
	publishMs := float64(publishTime.UnixNano()) / 1e6
	arrivalMs := float64(arrival.UnixNano()) / 1e6
	started, ended := body.StartedAtMs, body.EndedAtMs
	validReported := !math.IsNaN(started) && !math.IsNaN(ended) &&
		!math.IsInf(started, 0) && !math.IsInf(ended, 0) &&
		ended >= started &&
		started >= publishMs-clockToleranceMs &&
		ended <= arrivalMs+clockToleranceMs
	if validReported {
		if started < publishMs {
			started = publishMs
		}
		if ended > arrivalMs {
			ended = arrivalMs
		}
		if ended >= started {
			return runtimeInvocationInterval{
				eventID: eventID, identity: identity,
				startMs: started, endMs: ended,
			}
		}
	}
	workMs := body.WorkMs
	if math.IsNaN(workMs) || math.IsInf(workMs, 0) || workMs < 0 {
		workMs = 0
	}
	return runtimeInvocationInterval{
		eventID: eventID, identity: identity,
		startMs: arrivalMs - workMs, endMs: arrivalMs,
	}
}

func (s *runtimeCallbackSink) completedEventCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats.completedEvents
}

type runtimeCallbackSummary struct {
	totalCallbacks      int
	acceptedCallbacks   int
	completedEvents     int
	expectedEvents      int
	expectedInvocations int
	duplicates          int
	unknownEvents       int
	unexpectedHandlers  int
	orderDeviations     int
	missingEvents       int
	latencies           []time.Duration
	handlerDurationsMs  []float64
	intervals           []runtimeInvocationInterval
	lastCompletion      time.Time
}

func (s *runtimeCallbackSink) summary() runtimeCallbackSummary {
	s.mu.Lock()
	defer s.mu.Unlock()
	return runtimeCallbackSummary{
		totalCallbacks:      s.stats.totalCallbacks,
		acceptedCallbacks:   s.stats.acceptedCallbacks,
		completedEvents:     s.stats.completedEvents,
		expectedEvents:      s.expectedEvents,
		expectedInvocations: s.expectedEvents * len(s.expectedIdentities),
		duplicates:          s.stats.duplicates,
		unknownEvents:       s.stats.unknownEvents,
		unexpectedHandlers:  s.stats.unexpectedHandlers,
		orderDeviations:     s.stats.orderDeviations,
		missingEvents:       s.expectedEvents - s.stats.completedEvents,
		latencies:           append([]time.Duration(nil), s.stats.latencies...),
		handlerDurationsMs:  append([]float64(nil), s.stats.handlerDurationsMs...),
		intervals:           append([]runtimeInvocationInterval(nil), s.stats.intervals...),
		lastCompletion:      s.stats.lastCompletion,
	}
}

type runtimeCallbackDiagnostics struct {
	totalCallbacks     int
	acceptedCallbacks  int
	completedEvents    int
	duplicates         int
	unknownEvents      int
	unexpectedHandlers int
	orderDeviations    int
	missingEvents      int
	latencies          []time.Duration
	handlerDurationsMs []float64
	intervals          []runtimeInvocationInterval
	lastCompletion     time.Time
}

func (s *runtimeCallbackSink) lateDiagnostics() runtimeCallbackDiagnostics {
	s.mu.Lock()
	defer s.mu.Unlock()
	completed := 0
	for _, state := range s.events {
		if len(state.seen) == len(s.expectedByKey) {
			completed++
		}
	}
	return runtimeCallbackDiagnostics{
		totalCallbacks:     s.late.totalCallbacks,
		acceptedCallbacks:  s.late.acceptedCallbacks,
		completedEvents:    s.late.completedEvents,
		duplicates:         s.late.duplicates,
		unknownEvents:      s.late.unknownEvents,
		unexpectedHandlers: s.late.unexpectedHandlers,
		orderDeviations:    s.late.orderDeviations,
		missingEvents:      s.expectedEvents - completed,
		latencies:          append([]time.Duration(nil), s.late.latencies...),
		handlerDurationsMs: append([]float64(nil), s.late.handlerDurationsMs...),
		intervals:          append([]runtimeInvocationInterval(nil), s.late.intervals...),
		lastCompletion:     s.late.lastCompletion,
	}
}

func waitRuntimeCallbacks(
	sink *runtimeCallbackSink, workers []*runtimeWorker, timeout time.Duration,
) error {
	deadline := time.Now().Add(timeout)
	for {
		if sink.completedEventCount() == sink.expectedEvents {
			return nil
		}
		for _, w := range workers {
			if err, finished := w.result(); finished {
				return fmt.Errorf("worker %s exited before all callbacks: %v\n%s",
					w.nodeID, err, tailRuntimeLog(w.logPath, 8192))
			}
		}
		if time.Now().After(deadline) {
			sum := sink.summary()
			return fmt.Errorf("timed out waiting for callbacks: completed_events=%d/%d "+
				"accepted_invocations=%d/%d total_callbacks=%d duplicates=%d "+
				"unknown=%d unexpected=%d order_variants=%d",
				sum.completedEvents, sum.expectedEvents,
				sum.acceptedCallbacks, sum.expectedInvocations,
				sum.totalCallbacks, sum.duplicates, sum.unknownEvents,
				sum.unexpectedHandlers, sum.orderDeviations)
		}
		time.Sleep(runtimeBenchmarkCallbackPoll)
	}
}

func verifyRuntimeCallbacks(sum runtimeCallbackSummary) error {
	var errs []error
	if sum.completedEvents != sum.expectedEvents {
		errs = append(errs, fmt.Errorf("completed events = %d, want %d",
			sum.completedEvents, sum.expectedEvents))
	}
	if sum.totalCallbacks != sum.expectedInvocations {
		errs = append(errs, fmt.Errorf("callback count = %d, want %d",
			sum.totalCallbacks, sum.expectedInvocations))
	}
	if sum.acceptedCallbacks != sum.expectedInvocations {
		errs = append(errs, fmt.Errorf("accepted invocations = %d, want %d",
			sum.acceptedCallbacks, sum.expectedInvocations))
	}
	for _, c := range []struct {
		name string
		v    int
	}{
		{"duplicate callbacks", sum.duplicates},
		{"unknown event callbacks", sum.unknownEvents},
		{"unexpected handler callbacks", sum.unexpectedHandlers},
		{"missing event callbacks", sum.missingEvents},
	} {
		if c.v != 0 {
			errs = append(errs, fmt.Errorf("%s = %d, want 0", c.name, c.v))
		}
	}
	return errors.Join(errs...)
}
