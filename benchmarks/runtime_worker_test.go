//go:build benchmark

package benchmarks

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/client"

	"relay/internal/worker"
)

type runtimeWorker struct {
	nodeID     string
	pid        int
	cmd        *exec.Cmd
	logPath    string
	metricsURL string
	socketPath string
	done       chan struct{}

	mu      sync.Mutex
	waitErr error
}

func (w *runtimeWorker) result() (error, bool) {
	select {
	case <-w.done:
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.waitErr, true
	default:
		return nil, false
	}
}

func (w *runtimeWorker) stop() error {
	if err, finished := w.result(); finished {
		if err != nil {
			return fmt.Errorf("worker %s exited: %w", w.nodeID, err)
		}
		return nil
	}
	if err := w.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		if err2, finished := w.result(); finished {
			if err2 != nil {
				return fmt.Errorf("worker %s exited: %w", w.nodeID, err2)
			}
			return nil
		}
		return fmt.Errorf("signal worker %s: %w", w.nodeID, err)
	}
	timer := time.NewTimer(runtimeBenchmarkStopTimeout)
	defer timer.Stop()
	select {
	case <-w.done:
		err, _ := w.result()
		if err != nil {
			return fmt.Errorf("worker %s stopped with error: %w", w.nodeID, err)
		}
		return nil
	case <-timer.C:
		_ = w.cmd.Process.Kill()
		<-w.done
		return fmt.Errorf("worker %s did not stop within %s",
			w.nodeID, runtimeBenchmarkStopTimeout)
	}
}

func runtimeWorkerEnv(overrides map[string]string) []string {
	skipExact := map[string]bool{
		"BROKER": true, "DATABASE_URI": true, "NODE_ID": true,
		"METRICS_ADDR": true, "LOG_LEVEL": true, "HOT_RELOAD": true,
		"SECRETS_PROVIDER": true, "NETWORKS": true, "DISCOVERY_ADDR": true,
		"GIT_WEBHOOK_ADDR": true, "SERVICE_BIND_ADDR": true,
		"SERVICE_ADVERTISE_ADDR": true, "ROUTING_HOST_OVERRIDE": true,
		"MAX_CONCURRENT_INVOCATIONS": true, "MAX_CONCURRENT_BUILDS": true,
		"MAX_WARM_CONTAINERS": true, "MAX_BUFFERED_EVENTS": true,
		"MAX_EVENT_BYTES": true, "WARM_CONTAINER_IDLE_TIMEOUT": true,
		"RUNTIME_SHUTDOWN_GRACE_PERIOD": true, "DLQ_RETENTION": true,
		"STATS_RETENTION": true, "PYTHON_ZUVLOOP": true,
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_DURATION": true,
		"PYTHON_ZUVLOOP_SLOW_CALLBACK_CPU_TIME": true,
		"RELAY_OTEL_PROVIDER":                   true,
	}
	env := make([]string, 0, len(os.Environ())+len(overrides))
	for _, entry := range os.Environ() {
		key, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if skipExact[key] || strings.HasPrefix(key, "REDIS_") ||
			strings.HasPrefix(key, "NATS_") || strings.HasPrefix(key, "OTEL_") ||
			strings.HasPrefix(key, "INFISICAL_") {
			continue
		}
		env = append(env, entry)
	}
	for key, value := range overrides {
		env = append(env, key+"="+value)
	}
	sort.Strings(env)
	return env
}

func allocateRuntimePorts(t *testing.T, count int) []int {
	t.Helper()
	listeners := make([]net.Listener, 0, count)
	ports := make([]int, 0, count)
	for i := 0; i < count; i++ {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, l := range listeners {
				_ = l.Close()
			}
			t.Fatalf("allocate metrics port: %v", err)
		}
		listeners = append(listeners, listener)
		ports = append(ports, listener.Addr().(*net.TCPAddr).Port)
	}
	for _, l := range listeners {
		_ = l.Close()
	}
	return ports
}

func startRuntimeWorker(
	t *testing.T, dockerCli *client.Client, binary string,
	overrides map[string]string, nodeID string, metricsPort int,
) *runtimeWorker {
	t.Helper()
	envOverrides := make(map[string]string, len(overrides)+2)
	for k, v := range overrides {
		envOverrides[k] = v
	}
	envOverrides["NODE_ID"] = nodeID
	envOverrides["METRICS_ADDR"] = fmt.Sprintf("127.0.0.1:%d", metricsPort)

	logPath := filepath.Join(t.TempDir(), nodeID+".log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("create worker log %s: %v", logPath, err)
	}
	mountTarget := filepath.Dir(worker.SocketPath)
	script := `mount --make-rprivate / && ` +
		`mount -t tmpfs -o mode=0755 tmpfs "$1" && exec "$2" start`
	cmd := exec.Command("/bin/sh", "-c", script, "runtime-worker", mountTarget, binary)
	cmd.Env = runtimeWorkerEnv(envOverrides)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := launchRuntimeWorkerCommand(cmd); err != nil {
		_ = logFile.Close()
		t.Fatalf("prepare worker %s process: %v", nodeID, err)
	}
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		t.Fatalf("start worker %s: %v", nodeID, err)
	}
	w := &runtimeWorker{
		nodeID:     nodeID,
		pid:        cmd.Process.Pid,
		cmd:        cmd,
		logPath:    logPath,
		metricsURL: fmt.Sprintf("http://127.0.0.1:%d/metrics", metricsPort),
		socketPath: runtimeWorkerSocketPath(cmd.Process.Pid),
		done:       make(chan struct{}),
	}
	go func() {
		err := cmd.Wait()
		_ = logFile.Close()
		w.mu.Lock()
		w.waitErr = err
		w.mu.Unlock()
		close(w.done)
	}()
	t.Cleanup(func() {
		if err := w.stop(); err != nil {
			t.Errorf("stop worker %s: %v\n%s", nodeID, err, tailRuntimeLog(logPath, 8192))
		}
		removeRuntimeNodeContainers(t, dockerCli, nodeID)
		removeRuntimeControlNetwork(t, dockerCli, nodeID)
	})

	deadline := time.Now().Add(runtimeBenchmarkReadyTimeout)
	for {
		if err, finished := w.result(); finished {
			t.Fatalf("worker %s exited before readiness: %v\n%s",
				nodeID, err, tailRuntimeLog(logPath, 8192))
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		ready, _, err := worker.CheckReady(ctx, w.socketPath)
		cancel()
		if ready {
			return w
		}
		if err != nil && !errors.Is(err, worker.ErrNotReady) &&
			!errors.Is(err, worker.ErrReadyUnavailable) {
			t.Logf("worker %s readiness probe: %v", nodeID, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker %s did not become ready within %s\n%s",
				nodeID, runtimeBenchmarkReadyTimeout, tailRuntimeLog(logPath, 8192))
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func tailRuntimeLog(path string, max int) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Sprintf("(read worker log %s: %v)", path, err)
	}
	text := string(data)
	if len(text) <= max {
		return text
	}
	return text[len(text)-max:]
}

func readRuntimeWorkerSettings(path string) (runtimeWorkerSettings, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return runtimeWorkerSettings{}, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = stripRuntimeANSI(line)
		if !strings.Contains(line, "Concurrency limits") {
			continue
		}
		settings := runtimeWorkerSettings{
			maxBufferedEvents:        runtimeLogInt(line, "max_buffered_events"),
			maxConcurrentInvocations: runtimeLogInt(line, "max_concurrent_invocations"),
			maxConcurrentBuilds:      runtimeLogInt(line, "max_concurrent_builds"),
			maxWarmContainers:        runtimeLogInt(line, "max_warm_containers"),
			maxEventBytes:            runtimeLogValue(line, "max_event_bytes"),
		}
		if settings.maxBufferedEvents == 0 ||
			settings.maxConcurrentInvocations == 0 ||
			settings.maxConcurrentBuilds == 0 ||
			settings.maxWarmContainers == 0 ||
			settings.maxEventBytes == "" {
			return runtimeWorkerSettings{}, fmt.Errorf("incomplete Concurrency limits log line: %s", line)
		}
		return settings, nil
	}
	return runtimeWorkerSettings{}, fmt.Errorf("Concurrency limits log line not found")
}

func stripRuntimeANSI(line string) string {
	var b strings.Builder
	for i := 0; i < len(line); i++ {
		if line[i] != 0x1b {
			b.WriteByte(line[i])
			continue
		}
		i++
		for i < len(line) && line[i] != 'm' {
			i++
		}
	}
	return b.String()
}

func runtimeLogValue(line, key string) string {
	idx := strings.Index(line, key+"=")
	if idx < 0 {
		return ""
	}
	value := line[idx+len(key)+1:]
	if cut := strings.IndexAny(value, " \t\r\n"); cut >= 0 {
		value = value[:cut]
	}
	if cut := strings.IndexByte(value, 0x1b); cut >= 0 {
		value = value[:cut]
	}
	return strings.Trim(value, "\"")
}

func runtimeLogInt(line, key string) int {
	value := runtimeLogValue(line, key)
	n, err := strconv.Atoi(value)
	if err != nil {
		return 0
	}
	return n
}

func removeRuntimeNodeContainers(t *testing.T, cli *client.Client, nodeID string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	filters := make(client.Filters).Add("label", "relay.node_id="+nodeID)
	list, err := cli.ContainerList(ctx, client.ContainerListOptions{All: true, Filters: filters})
	if err != nil {
		t.Logf("container cleanup for node %s: %v", nodeID, err)
		return
	}
	for _, item := range list.Items {
		if item.Labels["relay.node_id"] != nodeID {
			continue
		}
		switch item.Labels["relay.type"] {
		case "event", "schedule", "service":
		default:
			continue
		}
		_, err := cli.ContainerRemove(ctx, item.ID, client.ContainerRemoveOptions{
			Force: true, RemoveVolumes: true,
		})
		if err != nil && !cerrdefs.IsNotFound(err) &&
			!errors.Is(err, cerrdefs.ErrConflict) {
			t.Logf("container cleanup %s for node %s: %v", item.ID, nodeID, err)
		}
	}
}

func removeRuntimeControlNetwork(t *testing.T, cli *client.Client, nodeID string) {
	if nodeID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	_, err := cli.NetworkRemove(ctx, "relay-control-"+nodeID,
		client.NetworkRemoveOptions{})
	if err != nil && !cerrdefs.IsNotFound(err) {
		t.Logf("control network cleanup for node %s: %v", nodeID, err)
	}
}

func removeRuntimeAppImages(t *testing.T, cli *client.Client, appName string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	filters := make(client.Filters).
		Add("label", "relay.type=app").
		Add("label", "relay.app="+appName)
	images, err := cli.ImageList(ctx, client.ImageListOptions{Filters: filters})
	if err != nil {
		t.Logf("cleanup app image list %s: %v", appName, err)
		return
	}
	for _, img := range images.Items {
		if img.Labels["relay.type"] != "app" || img.Labels["relay.app"] != appName {
			continue
		}
		if _, err := cli.ImageRemove(ctx, img.ID,
			client.ImageRemoveOptions{Force: true}); err != nil &&
			!cerrdefs.IsNotFound(err) {
			t.Logf("cleanup app image %s: %v", img.ID, err)
		}
	}
}
