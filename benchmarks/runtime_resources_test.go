//go:build benchmark

package benchmarks

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	containertypes "github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	goredis "github.com/redis/go-redis/v9"
)

type runtimeProcSample struct {
	cpuSeconds float64
	rssBytes   int64
	ok         bool
}

func runtimeWorkersProc(workers []*runtimeWorker) runtimeProcSample {
	var total runtimeProcSample
	for _, w := range workers {
		cpu, rss, ok := runtimeWorkerProcMetrics(w.pid)
		if !ok {
			return runtimeProcSample{ok: false}
		}
		total.cpuSeconds += cpu
		total.rssBytes += rss
		total.ok = true
	}
	return total
}

func runtimeWorkersRSS(workers []*runtimeWorker) (int64, bool) {
	var total int64
	for _, w := range workers {
		_, rss, ok := runtimeWorkerProcMetrics(w.pid)
		if !ok {
			return 0, false
		}
		total += rss
	}
	return total, true
}

type appContainerStat struct {
	cpuNs    uint64
	memBytes uint64
}

func snapshotAppContainers(
	ctx context.Context, cli *client.Client, nodeIDs []string,
) (map[string]appContainerStat, error) {
	result := make(map[string]appContainerStat)
	for _, nodeID := range nodeIDs {
		filters := make(client.Filters).Add("label", "relay.node_id="+nodeID)
		list, err := cli.ContainerList(ctx,
			client.ContainerListOptions{All: false, Filters: filters})
		if err != nil {
			return nil, fmt.Errorf("list containers for node %s: %w", nodeID, err)
		}
		for _, item := range list.Items {
			if item.Labels["relay.node_id"] != nodeID ||
				item.Labels["relay.type"] != "event" {
				continue
			}
			statsResult, err := cli.ContainerStats(ctx, item.ID,
				client.ContainerStatsOptions{Stream: false})
			if err != nil {
				return nil, fmt.Errorf("container stats %s: %w", item.ID, err)
			}
			var stats containertypes.StatsResponse
			decodeErr := json.NewDecoder(statsResult.Body).Decode(&stats)
			closeErr := statsResult.Body.Close()
			if decodeErr != nil {
				return nil, fmt.Errorf("decode container stats %s: %w", item.ID, decodeErr)
			}
			if closeErr != nil {
				return nil, fmt.Errorf("close container stats %s: %w", item.ID, closeErr)
			}
			mem := stats.MemoryStats.Usage
			if inactive, ok := stats.MemoryStats.Stats["total_inactive_file"]; ok && inactive <= mem {
				mem -= inactive
			} else if inactive, ok := stats.MemoryStats.Stats["inactive_file"]; ok && inactive <= mem {
				mem -= inactive
			}
			result[item.ID] = appContainerStat{
				cpuNs:    stats.CPUStats.CPUUsage.TotalUsage,
				memBytes: mem,
			}
		}
	}
	return result, nil
}

type runtimeResourceSampler struct {
	env      runtimeBenchmarkEnv
	workers  []*runtimeWorker
	nodeIDs  []string
	broker   string
	redis    *goredis.Client
	probe    *varzProbe
	procOK   bool
	appOK    bool
	stopCh   chan struct{}
	doneCh   chan struct{}
	stopOnce sync.Once

	mu               sync.Mutex
	workerRSSPeak    int64
	appLastCPU       map[string]uint64
	appMemPeak       int64
	appContainersMax int
	brokerMemPeak    int64
	brokerCPUMax     float64
	brokerCPUSamples int
}

func newRuntimeResourceSampler(
	env runtimeBenchmarkEnv, workers []*runtimeWorker, nodeIDs []string,
	broker string, redis *goredis.Client, probe *varzProbe,
	procOK, appOK bool,
) *runtimeResourceSampler {
	return &runtimeResourceSampler{
		env: env, workers: workers, nodeIDs: nodeIDs,
		broker: broker, redis: redis, probe: probe,
		procOK: procOK, appOK: appOK,
		appLastCPU: make(map[string]uint64),
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
}

func (s *runtimeResourceSampler) start() {
	go func() {
		defer close(s.doneCh)
		local := time.NewTicker(runtimeBenchmarkLocalSample)
		defer local.Stop()
		var ticks int
		for {
			select {
			case <-s.stopCh:
				return
			case <-local.C:
				if s.procOK {
					if rss, ok := runtimeWorkersRSS(s.workers); ok {
						s.recordWorkerRSS(rss)
					}
				}
				ticks++
				if ticks%runtimeBenchmarkRemoteSampleTick == 0 {
					s.sampleRemote()
				}
			}
		}
	}()
}

func (s *runtimeResourceSampler) stop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
		<-s.doneCh
	})
}

func (s *runtimeResourceSampler) sampleRemote() {
	if s.appOK {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		snap, err := snapshotAppContainers(ctx, s.env.docker, s.nodeIDs)
		cancel()
		if err == nil {
			s.applyAppSnapshot(snap)
		}
	}
	switch s.broker {
	case "redis":
		if s.redis != nil {
			if mem, ok := runtimeRedisMemory(s.redis); ok {
				s.recordBrokerMem(mem)
			}
		}
	case "nats":
		if s.probe != nil {
			if sample, ok := s.probe.fetch(); ok {
				s.recordBrokerSample(sample.memBytes, sample.cpuPercent)
			}
		}
	}
}

func (s *runtimeResourceSampler) recordWorkerRSS(rss int64) {
	s.mu.Lock()
	if rss > s.workerRSSPeak {
		s.workerRSSPeak = rss
	}
	s.mu.Unlock()
}

func (s *runtimeResourceSampler) applyAppSnapshot(snap map[string]appContainerStat) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var memSum uint64
	for id, stat := range snap {
		s.appLastCPU[id] = stat.cpuNs
		memSum += stat.memBytes
	}
	if int64(memSum) > s.appMemPeak {
		s.appMemPeak = int64(memSum)
	}
	if len(snap) > s.appContainersMax {
		s.appContainersMax = len(snap)
	}
}

func (s *runtimeResourceSampler) recordBrokerMem(mem int64) {
	s.mu.Lock()
	if mem > s.brokerMemPeak {
		s.brokerMemPeak = mem
	}
	s.mu.Unlock()
}

func (s *runtimeResourceSampler) recordBrokerSample(mem int64, cpuPct float64) {
	s.mu.Lock()
	if mem > s.brokerMemPeak {
		s.brokerMemPeak = mem
	}
	if cpuPct > s.brokerCPUMax {
		s.brokerCPUMax = cpuPct
	}
	s.brokerCPUSamples++
	s.mu.Unlock()
}

func (s *runtimeResourceSampler) appResources(
	start map[string]appContainerStat,
) (cpuSeconds float64, memPeak int64, containers int, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.appOK {
		return -1, -1, -1, false
	}
	var cpuNs uint64
	for id, endCPU := range s.appLastCPU {
		var startCPU uint64
		if stat, ok := start[id]; ok {
			startCPU = stat.cpuNs
		}
		if endCPU > startCPU {
			cpuNs += endCPU - startCPU
		}
	}
	return float64(cpuNs) / 1e9, s.appMemPeak, s.appContainersMax, true
}

func (s *runtimeResourceSampler) values() (
	workerRSSPeak, brokerMemPeak int64, brokerCPUMax float64, brokerCPUSamples int,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.workerRSSPeak, s.brokerMemPeak, s.brokerCPUMax, s.brokerCPUSamples
}

func runtimeRedisMemory(cli *goredis.Client) (int64, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	info, err := cli.Info(ctx, "memory").Result()
	if err != nil {
		return 0, false
	}
	raw, ok := infoValue(info, "used_memory")
	if !ok {
		return 0, false
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, false
	}
	return int64(value), true
}
