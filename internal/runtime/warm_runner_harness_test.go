//go:build !integration && !e2e

package runtime

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"relay/internal/app"
	"relay/internal/observability/metrics"
)

// WarmTestContainer is the external-test handle for a fake execution container
// created by WarmRunnerHarness. It exposes observation and release controls
// without exporting the cache's reusableContainer contract.
type WarmTestContainer struct {
	fake        *fakeContainer
	release     chan struct{}
	releaseOnce sync.Once
}

// NewWarmTestContainer returns a healthy non-blocking fake execution container.
func NewWarmTestContainer() *WarmTestContainer {
	return &WarmTestContainer{fake: &fakeContainer{}}
}

// NewBlockingWarmTestContainer returns a fake execution container whose Invoke
// signals Entered once and blocks until Release is called.
func NewBlockingWarmTestContainer(buffer int) *WarmTestContainer {
	release := make(chan struct{})
	return &WarmTestContainer{
		fake: &fakeContainer{
			release: release,
			entered: make(chan struct{}, buffer),
		},
		release: release,
	}
}

// Entered reports each Invoke entry; it is nil for a non-blocking container.
func (c *WarmTestContainer) Entered() <-chan struct{} {
	return c.fake.entered
}

// Release unblocks a blocking container's Invoke. It is idempotent.
func (c *WarmTestContainer) Release() {
	if c.release == nil {
		return
	}
	c.releaseOnce.Do(func() { close(c.release) })
}

// ArmGate makes subsequent Invoke calls block until ReleaseGate, so a
// later phase can barrier on this container again even after its
// permanent release was closed. Arming is a no-op while a gate is
// already armed. Arm only while the container is idle.
func (c *WarmTestContainer) ArmGate() {
	c.fake.mu.Lock()
	defer c.fake.mu.Unlock()
	if c.fake.entered == nil {
		c.fake.entered = make(chan struct{}, 64)
	}
	if c.fake.gate == nil {
		c.fake.gate = make(chan struct{})
	}
}

// ReleaseGate unblocks any Invoke blocked on the armed gate and disarms
// it, so later invocations pass through. It is idempotent.
func (c *WarmTestContainer) ReleaseGate() {
	c.fake.mu.Lock()
	gate := c.fake.gate
	c.fake.gate = nil
	c.fake.mu.Unlock()
	if gate != nil {
		close(gate)
	}
}

func (c *WarmTestContainer) Calls() int {
	return c.fake.calls()
}

func (c *WarmTestContainer) DiscardReasons() []string {
	return c.fake.reasons()
}

func (c *WarmTestContainer) Dead() bool {
	return c.fake.dead()
}

// WarmRunnerHarness constructs a production Manager and containerCache without
// Docker for external runtime_test scenarios that drive Runner.Handle. It only
// injects the Manager's existing container-start and image-resolution seams; all
// admission, cache, execution, and shutdown paths remain the production ones.
type WarmRunnerHarness struct {
	manager *Manager

	mu               sync.Mutex
	imageResolver    func(context.Context, string) error
	containerBuilder func(string, int) *WarmTestContainer
	created          map[string][]*WarmTestContainer
	creations        int
	resolves         map[string]int
}

// NewWarmRunnerHarness builds a Docker-less Manager with the production
// containerCache and warm-container bound. The logger and metrics registry may
// be nil (Manager's nil-safe defaults apply).
func NewWarmRunnerHarness(
	logger *slog.Logger,
	registry *metrics.Registry,
	maxConcurrentInvocations, maxWarmContainers int,
) *WarmRunnerHarness {
	m := &Manager{
		log:                      logger,
		metrics:                  registry,
		maxConcurrentInvocations: maxConcurrentInvocations,
		maxWarmContainers:        maxWarmContainers,
		containers:               newContainerCache(),
	}
	m.containers.metrics = registry
	m.containers.ops = m.opsCoord()
	m.containers.maxWarm = maxWarmContainers
	m.containers.publishWarmCapacity()
	m.leases = newImageCoordinator()

	h := &WarmRunnerHarness{
		manager:  m,
		created:  map[string][]*WarmTestContainer{},
		resolves: map[string]int{},
	}
	m.resolveImageIdentityFn = h.resolveImage
	m.startContainerFn = h.startContainer
	return h
}

// Manager returns the production Manager the harness owns.
func (h *WarmRunnerHarness) Manager() *Manager {
	return h.manager
}

// SetImageResolver installs the deterministic image-resolution outcome. A nil
// resolver resolves every image successfully. The callback runs outside the
// harness lock and may block on test barriers.
func (h *WarmRunnerHarness) SetImageResolver(
	resolve func(context.Context, string) error,
) {
	h.mu.Lock()
	h.imageResolver = resolve
	h.mu.Unlock()
}

// SetContainerBuilder chooses the fake container for each per-app create index.
// A nil builder or nil returned container creates a non-blocking container.
func (h *WarmRunnerHarness) SetContainerBuilder(
	build func(appName string, createIndex int) *WarmTestContainer,
) {
	h.mu.Lock()
	h.containerBuilder = build
	h.mu.Unlock()
}

func (h *WarmRunnerHarness) resolveImage(
	ctx context.Context, ref, fingerprint string,
) (resolvedImage, error) {
	h.mu.Lock()
	h.resolves[ref]++
	resolve := h.imageResolver
	h.mu.Unlock()
	if resolve != nil {
		if err := resolve(ctx, ref); err != nil {
			return resolvedImage{}, err
		}
	}
	return resolvedImage{
		ref: ref, id: "sha256:" + ref, fingerprint: fingerprint,
	}, nil
}

func (h *WarmRunnerHarness) startContainer(
	_ context.Context, appName string, _ resolvedImage, _ []string,
	_ app.ResourceLimits, _ RunMeta,
) (reusableContainer, error) {
	h.mu.Lock()
	index := len(h.created[appName])
	h.created[appName] = append(h.created[appName], nil)
	h.creations++
	builder := h.containerBuilder
	h.mu.Unlock()

	var container *WarmTestContainer
	if builder != nil {
		container = builder(appName, index)
	}
	if container == nil {
		container = NewWarmTestContainer()
	}

	h.mu.Lock()
	h.created[appName][index] = container
	h.mu.Unlock()
	return container.fake, nil
}

// SeedPool creates one idle pooled container for prepared without invoking a
// handler, mirroring Manager.Execute's image resolution, generation config,
// concurrency clip, and pool identity exactly — so a blocking fake container
// stays blocked only for real executions. It returns the created container.
func (h *WarmRunnerHarness) SeedPool(prepared *Prepared) (*WarmTestContainer, error) {
	m := h.manager
	ctx := context.Background()
	limits := m.containers.appResources(prepared.Name)
	config := runtimeVersionConfig(limits.Fingerprint(), "")
	img, err := m.executionImageIdentity(ctx, prepared)
	if err != nil {
		return nil, fmt.Errorf("seed %s: image identity: %w", prepared.Name, err)
	}
	start := func() (reusableContainer, error) {
		return h.startContainer(ctx, prepared.Name, img, nil, limits, RunMeta{})
	}
	lease, err := m.containers.acquireVersion(ctx, prepared.Name,
		img.identity(), config, m.clipConcurrency(prepared.Concurrency), start)
	if err != nil {
		return nil, fmt.Errorf("seed %s: %w", prepared.Name, err)
	}
	lease.release()
	created := h.Containers(prepared.Name)
	if len(created) == 0 {
		return nil, fmt.Errorf("seed %s: pool recorded no container", prepared.Name)
	}
	return created[len(created)-1], nil
}

// Containers returns the fake containers created for appName in creation order.
func (h *WarmRunnerHarness) Containers(appName string) []*WarmTestContainer {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*WarmTestContainer(nil), h.created[appName]...)
}

// Creations returns the total number of fake container creations.
func (h *WarmRunnerHarness) Creations() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.creations
}

// Resolves returns the image-resolution count for ref.
func (h *WarmRunnerHarness) Resolves(ref string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.resolves[ref]
}

// WarmUsage returns the current global warm-budget slot usage.
func (h *WarmRunnerHarness) WarmUsage() int {
	cc := h.manager.containers
	cc.warmMu.Lock()
	defer cc.warmMu.Unlock()
	return cc.warmCount
}

// ReservedIdleCandidates returns the number of exclusively reserved idle
// containers across every app pool.
func (h *WarmRunnerHarness) ReservedIdleCandidates() int {
	cc := h.manager.containers
	cc.mu.Lock()
	pools := make([]*appPool, 0, len(cc.pools))
	for _, p := range cc.pools {
		pools = append(pools, p)
	}
	cc.mu.Unlock()

	reserved := 0
	countGeneration := func(g *generation) {
		if g == nil {
			return
		}
		for _, pc := range g.idle {
			if pc.reservedBy != nil {
				reserved++
			}
		}
	}
	for _, p := range pools {
		p.mu.Lock()
		countGeneration(p.active)
		for _, g := range p.draining {
			countGeneration(g)
		}
		p.mu.Unlock()
	}
	return reserved
}

// Demand returns appName's outstanding pending and granted warm demand.
func (h *WarmRunnerHarness) Demand(appName string) (pending, granted int) {
	cc := h.manager.containers
	cc.mu.Lock()
	p := cc.pools[appName]
	cc.mu.Unlock()
	if p == nil {
		return 0, 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pendingDemands, p.grantedDemands
}
