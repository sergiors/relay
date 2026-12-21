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
	EventID string  `json:"eventId"`
	Handler string  `json:"handler"`
	WorkMs  float64 `json:"workMs"`
}

type runtimeCallbackServer struct {
	callbackURL string
	mu          sync.RWMutex
	sink        *runtimeCallbackSink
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
	sink := c.sink
	c.mu.RUnlock()
	if sink != nil {
		sink.record(arrival, body.EventID, body.Handler, body.WorkMs)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *runtimeCallbackServer) setSink(sink *runtimeCallbackSink) {
	c.mu.Lock()
	c.sink = sink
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
	mu             sync.Mutex
	expectedEvents int
	expectedTags   []string
	expectedSet    map[string]bool
	events         map[string]*runtimeCallbackEventState

	totalCallbacks     int
	acceptedCallbacks  int
	completedEvents    int
	duplicates         int
	unknownEvents      int
	unexpectedHandlers int
	orderErrors        int
	latencies          []time.Duration
	handlerDurationsMs []float64
	lastCompletion     time.Time
}

func newRuntimeCallbackSink(size int, expectedTags []string) *runtimeCallbackSink {
	set := make(map[string]bool, len(expectedTags))
	for _, tag := range expectedTags {
		set[tag] = true
	}
	return &runtimeCallbackSink{
		expectedEvents: size,
		expectedTags:   append([]string(nil), expectedTags...),
		expectedSet:    set,
		events:         make(map[string]*runtimeCallbackEventState, size),
	}
}

func (s *runtimeCallbackSink) markPublish(eventID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events[eventID] = &runtimeCallbackEventState{
		publishTime: time.Now(),
		seen:        make(map[string]bool, len(s.expectedTags)),
	}
}

func (s *runtimeCallbackSink) record(
	arrival time.Time, eventID, handler string, workMs float64,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.totalCallbacks++
	state, ok := s.events[eventID]
	if !ok {
		s.unknownEvents++
		return
	}
	if !s.expectedSet[handler] {
		s.unexpectedHandlers++
		return
	}
	if state.seen[handler] {
		s.duplicates++
		return
	}
	state.seen[handler] = true
	s.acceptedCallbacks++
	if len(state.order) < len(s.expectedTags) {
		state.order = append(state.order, handler)
	}
	if !math.IsNaN(workMs) && !math.IsInf(workMs, 0) {
		s.handlerDurationsMs = append(s.handlerDurationsMs, workMs)
	}
	if len(state.seen) == len(s.expectedSet) {
		s.completedEvents++
		if len(state.order) != len(s.expectedTags) {
			s.orderErrors++
		} else {
			for i, want := range s.expectedTags {
				if state.order[i] != want {
					s.orderErrors++
					break
				}
			}
		}
		if arrival.After(s.lastCompletion) {
			s.lastCompletion = arrival
		}
		latency := arrival.Sub(state.publishTime)
		if latency < 0 {
			latency = 0
		}
		s.latencies = append(s.latencies, latency)
	}
}

func (s *runtimeCallbackSink) completedEventCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.completedEvents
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
	orderErrors         int
	missingEvents       int
	latencies           []time.Duration
	handlerDurationsMs  []float64
	lastCompletion      time.Time
}

func (s *runtimeCallbackSink) summary() runtimeCallbackSummary {
	s.mu.Lock()
	defer s.mu.Unlock()
	return runtimeCallbackSummary{
		totalCallbacks:      s.totalCallbacks,
		acceptedCallbacks:   s.acceptedCallbacks,
		completedEvents:     s.completedEvents,
		expectedEvents:      s.expectedEvents,
		expectedInvocations: s.expectedEvents * len(s.expectedTags),
		duplicates:          s.duplicates,
		unknownEvents:       s.unknownEvents,
		unexpectedHandlers:  s.unexpectedHandlers,
		orderErrors:         s.orderErrors,
		missingEvents:       s.expectedEvents - s.completedEvents,
		latencies:           append([]time.Duration(nil), s.latencies...),
		handlerDurationsMs:  append([]float64(nil), s.handlerDurationsMs...),
		lastCompletion:      s.lastCompletion,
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
				"unknown=%d unexpected=%d order_errors=%d",
				sum.completedEvents, sum.expectedEvents,
				sum.acceptedCallbacks, sum.expectedInvocations,
				sum.totalCallbacks, sum.duplicates, sum.unknownEvents,
				sum.unexpectedHandlers, sum.orderErrors)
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
		{"callback order errors", sum.orderErrors},
		{"missing event callbacks", sum.missingEvents},
	} {
		if c.v != 0 {
			errs = append(errs, fmt.Errorf("%s = %d, want 0", c.name, c.v))
		}
	}
	return errors.Join(errs...)
}
