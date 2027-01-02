//go:build !integration && !e2e

package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/testutil"
)

type fairWarmGrant struct {
	app    string
	permit *WarmPermit
}

func TestWarmCandidateRaceFindsAvailableSurplus(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 4)
	seedActiveSurplusDonors(t, cc, ff, clk)
	demandA := beginTestDemand(cc, "fn-a")
	demandB := beginTestDemand(cc, "fn-b")
	defer demandA.Release()
	defer demandB.Release()

	request := WarmRequest{App: "fn-c", Image: "img-1"}
	loserCandidates := cc.pickIdleCandidates(WarmRequest{})
	winnerCandidates := cc.pickIdleCandidates(WarmRequest{})
	if len(loserCandidates) != 2 || len(winnerCandidates) != 2 {
		t.Fatalf("candidate snapshots have %d and %d entries, want two surplus donors",
			len(loserCandidates), len(winnerCandidates))
	}
	if loserCandidates[0].pc != winnerCandidates[0].pc {
		t.Fatalf("initial donor selections differ: loser=%p winner=%p",
			loserCandidates[0].pc, winnerCandidates[0].pc)
	}
	if loserCandidates[1].pc == loserCandidates[0].pc {
		t.Fatal("candidate selection failed before the race")
	}

	winner := winnerCandidates[0].pool.tryReserveDonorCandidate(
		context.Background(), winnerCandidates[0], cc, request)
	if winner == nil {
		t.Fatal("competitor failed to reserve the initial donor")
	}
	defer winner.Release()

	loser := cc.reserveIdleCandidates(context.Background(), WarmRequest{}, loserCandidates)
	if loser == nil {
		t.Fatal("loser made no progress after its initial donor was reserved")
	}
	defer loser.Release()
	if got := permitCandidate(t, loser); got != loserCandidates[1].pc {
		t.Fatalf("loser candidate = %p, want second eligible donor %p",
			got, loserCandidates[1].pc)
	}
	if got := permitCandidate(t, winner); got != winnerCandidates[0].pc {
		t.Fatal("competitor no longer holds the winning candidate")
	}
	if got := pcReservedBy(winnerCandidates[0].pool, winnerCandidates[0].pc); got != winner {
		t.Fatalf("winning donor reservedBy = %p, want winner permit %p",
			got, winner)
	}
	if got := pcReservedBy(loserCandidates[1].pool, loserCandidates[1].pc); got != loser {
		t.Fatalf("alternate donor reservedBy = %p, want loser permit %p",
			got, loser)
	}
	if got := warmCount(cc); got != 4 {
		t.Fatalf("warmCount while winner and loser both hold reservations = %d, "+
			"want 4 (reservations never change warm accounting)", got)
	}
	loser.Release()
	if got := pcReservedBy(loserCandidates[1].pool, loserCandidates[1].pc); got != nil {
		t.Fatalf("released loser still owns its donor: reservedBy = %p", got)
	}
	if got := warmCount(cc); got != 4 {
		t.Fatalf("warmCount after loser release = %d, want 4", got)
	}

	admitted, notify, err := cc.tryReserveWarmFor(context.Background(), request)
	if err != nil || admitted == nil || notify != nil {
		t.Fatalf("production admission with winner held = (%v, %v, %v), want alternate permit",
			admitted, notify, err)
	}
	defer admitted.Release()
	if got := permitCandidate(t, admitted); got != winnerCandidates[1].pc {
		t.Fatalf("production admission candidate = %p, want alternate surplus %p",
			got, winnerCandidates[1].pc)
	}
	if got := permitCandidate(t, winner); got != winnerCandidates[0].pc {
		t.Fatal("production admission displaced the held winner")
	}
	if got := pcReservedBy(winnerCandidates[1].pool, winnerCandidates[1].pc); got != admitted {
		t.Fatalf("alternate donor reservedBy = %p, want admitted permit %p",
			got, admitted)
	}
	if got := pcReservedBy(winnerCandidates[0].pool, winnerCandidates[0].pc); got != winner {
		t.Fatalf("winning donor after production admission reservedBy = %p, "+
			"want winner permit %p", got, winner)
	}
	if got := warmCount(cc); got != 4 {
		t.Fatalf("warmCount with winner and admitted both holding = %d, want 4", got)
	}
	admitted.Release()
	winner.Release()
	if got := warmCount(cc); got != 4 {
		t.Fatalf("warmCount after every reservation released = %d, want 4 "+
			"(unchanged warm accounting)", got)
	}
}

func TestWarmCandidateRaceBaselineSingleCandidateMissesAlternate(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 4)
	seedActiveSurplusDonors(t, cc, ff, clk)
	demandA := beginTestDemand(cc, "fn-a")
	demandB := beginTestDemand(cc, "fn-b")
	defer demandA.Release()
	defer demandB.Release()

	selected := cc.pickIdleCandidates(WarmRequest{})
	if len(selected) != 2 {
		t.Fatalf("selected candidates = %d, want two surplus donors", len(selected))
	}
	request := WarmRequest{App: "fn-c", Image: "img-1"}
	winner := selected[0].pool.tryReserveDonorCandidate(
		context.Background(), selected[0], cc, request)
	if winner == nil {
		t.Fatal("competitor failed to reserve the initially selected donor")
	}
	defer winner.Release()

	loser := selected[0].pool.tryReserveDonorCandidate(
		context.Background(), selected[0], cc, request)
	if loser != nil {
		loser.Release()
		t.Fatal("stale single-candidate attempt unexpectedly succeeded")
	}
	if alternate := selected[1].pool.tryReserveDonorCandidate(
		context.Background(), selected[1], cc, request); alternate == nil {
		t.Fatal("baseline scenario has no alternate eligible surplus")
	} else {
		alternate.Release()
	}
}

func TestWarmConcurrentAdmissionsFindDistinctSurplusDonors(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 4)
	seedActiveSurplusDonors(t, cc, ff, clk)
	demandA := beginTestDemand(cc, "fn-a")
	demandB := beginTestDemand(cc, "fn-b")
	defer demandA.Release()
	defer demandB.Release()

	type result struct {
		permit *WarmPermit
		notify <-chan struct{}
		err    error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, appName := range []string{"fn-c", "fn-d"} {
		go func(appName string) {
			<-start
			permit, notify, err := cc.tryReserveWarmFor(context.Background(),
				WarmRequest{App: appName, Image: "img-1"})
			results <- result{permit: permit, notify: notify, err: err}
		}(appName)
	}
	close(start)

	first, second := <-results, <-results
	for _, admission := range []result{first, second} {
		if admission.err != nil || admission.permit == nil || admission.notify != nil {
			t.Fatalf("concurrent admission = (%v, %v, %v), want a candidate permit",
				admission.permit, admission.notify, admission.err)
		}
		defer admission.permit.Release()
	}
	if permitCandidate(t, first.permit) == permitCandidate(t, second.permit) {
		t.Fatal("concurrent admissions reserved the same donor")
	}
	if got := warmCount(cc); got != 4 {
		t.Fatalf("warmCount after concurrent admissions = %d, want hard bound 4", got)
	}
}

func seedActiveSurplusDonors(
	t *testing.T, cc *containerCache, ff *fakeFactory, clk *fakeClock,
) {
	t.Helper()
	for _, appName := range []string{"fn-a", "fn-b"} {
		leases := make([]*containerLease, 0, 2)
		for range 2 {
			lease, err := cc.acquire(context.Background(), appName, "img-1", 2, ff.start())
			if err != nil {
				t.Fatalf("acquire %s replica: %v", appName, err)
			}
			leases = append(leases, lease)
		}
		leases[0].release()
		clk.Advance(time.Second)
		leases[1].release()
		clk.Advance(time.Second)
	}
}

func beginTestDemand(cc *containerCache, appName string) WarmDemandRegistration {
	return cc.beginAppDemand(appName, 1)
}

func TestWarmDemandReleaseChangesDonorEligibility(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 2)

	for _, appName := range []string{"fn-a", "fn-b"} {
		if err := runInvoke(t, cc, ff, appName, "img-1", 1, "h"); err != nil {
			t.Fatalf("seed %s: %v", appName, err)
		}
		clk.Advance(time.Second)
	}

	poolA := cc.poolFor("fn-a", 1)
	demandA := beginTestDemand(cc, "fn-a")
	secondDemandA := beginTestDemand(cc, "fn-a")

	candidates := cc.pickIdleCandidates(WarmRequest{})
	if len(candidates) < 2 || candidates[0].pool.name != "fn-b" {
		t.Fatalf("first donor while A has active demand = %+v, want inactive B", candidates)
	}

	demandA.Release()
	poolA.mu.Lock()
	gotDemandCount := poolA.pendingDemands
	poolA.mu.Unlock()
	if got := gotDemandCount; got != 1 {
		t.Fatalf("active demand count after one release = %d, want 1", got)
	}
	candidates = cc.pickIdleCandidates(WarmRequest{})
	if len(candidates) < 2 || candidates[0].pool.name != "fn-b" {
		t.Fatalf("donor after partial demand release = %+v, want inactive B", candidates)
	}

	secondDemandA.Release()
	candidates = cc.pickIdleCandidates(WarmRequest{})
	if len(candidates) < 2 || candidates[0].pool != poolA {
		t.Fatalf("first donor after demand cleanup = %+v, want oldest inactive A", candidates)
	}
}

func TestWarmDemandAdmitHandsOffToBusyContainerAccounting(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 2)
	for _, appName := range []string{"fn-a", "fn-b"} {
		if err := runInvoke(t, cc, ff, appName, "img-1", 1, "h"); err != nil {
			t.Fatalf("seed %s: %v", appName, err)
		}
		clk.Advance(time.Second)
	}

	demand := beginTestDemand(cc, "fn-a")
	defer demand.Release()
	candidates := cc.pickIdleCandidates(WarmRequest{})
	if len(candidates) != 2 || candidates[0].pool.name != "fn-b" {
		t.Fatalf("pending A demand donor order = %+v, want B then protected A", candidates)
	}
	if !candidates[1].protected {
		t.Fatal("A's only idle replica was not marked as required by pending demand")
	}

	demand.Admit()
	lease, err := cc.acquire(context.Background(), "fn-a", "img-1", 1, ff.start())
	if err != nil {
		t.Fatalf("acquire admitted A execution: %v", err)
	}
	poolA := cc.poolFor("fn-a", 1)
	poolA.mu.Lock()
	pending, busy := poolA.pendingDemands, len(poolA.active.busy)
	poolA.mu.Unlock()
	if pending != 0 || busy != 1 {
		t.Fatalf("after admission: pending=%d busy=%d, want pending 0 and busy 1",
			pending, busy)
	}
	lease.release()
	candidates = cc.pickIdleCandidates(WarmRequest{})
	for _, candidate := range candidates {
		if candidate.pool == poolA {
			if candidate.protected {
				t.Fatal("A stayed protected after its request moved to busy-container accounting")
			}
			return
		}
	}
	t.Fatal("A idle replica missing from donor candidates after cache accounting handoff")
}

func TestWarmDemandGrantTransfersToManagerLeaseAccounting(t *testing.T) {
	manager := &Manager{
		log:                      testutil.DiscardLogger(),
		maxConcurrentInvocations: 2,
		maxWarmContainers:        2,
		containers:               newContainerCache(),
	}
	setWarm(manager.containers, 2)
	manager.resolveImageIdentityFn = func(
		_ context.Context, ref, _ string,
	) (resolvedImage, error) {
		return resolvedImage{ref: ref, id: "sha256:" + ref, fingerprint: "fp"}, nil
	}
	container := newBlockingContainer(1)
	manager.startContainerFn = func(
		_ context.Context, _ string, _ resolvedImage, _ []string,
		_ app.ResourceLimits, _ RunMeta,
	) (reusableContainer, error) {
		return container, nil
	}
	t.Cleanup(func() { _ = manager.Close() })

	prepared := &Prepared{
		Name: "fn", Image: "img-1", Fingerprint: "fp",
		Concurrency: 1,
	}
	request := WarmRequest{
		App: prepared.Name, Image: prepared.Image,
		Concurrency: prepared.Concurrency,
	}
	demand := manager.BeginWarmDemand(request)
	ctx := WithWarmDemandRegistration(context.Background(), demand)
	permit, notify, err := manager.TryAcquireWarmPermitFor(ctx, request)
	if err != nil || permit == nil || notify != nil {
		t.Fatalf("warm grant = (%v, %v, %v), want a counted permit",
			permit, notify, err)
	}
	pool := manager.containers.poolFor(prepared.Name, 1)
	pool.mu.Lock()
	pending, granted := pool.pendingDemands, pool.grantedDemands
	pool.mu.Unlock()
	if pending != 0 || granted != 1 {
		t.Fatalf("demand after grant = pending %d granted %d, want 0 and 1",
			pending, granted)
	}

	done := make(chan error, 1)
	go func() {
		done <- manager.Execute(WithWarmPermit(ctx, permit), prepared,
			"handler", []byte(`{}`), nil)
	}()
	waitRegressionSignal(t, container.entered, "manager execution to lease the container")
	pool.mu.Lock()
	pending, granted = pool.pendingDemands, pool.grantedDemands
	busy := len(pool.active.busy)
	creating := pool.creating
	pool.mu.Unlock()
	if pending != 0 || granted != 0 || busy != 1 || creating != 0 {
		t.Errorf("demand/resource handoff pending=%d granted=%d busy=%d creating=%d, want 0/0/1/0",
			pending, granted, busy, creating)
	}
	if got := warmCount(manager.containers); got != 1 {
		t.Errorf("warm count during handler = %d, want 1", got)
	}

	close(container.release)
	if err := waitRegressionErr(t, done); err != nil {
		t.Fatalf("Manager.Execute = %v", err)
	}
	demand.Release()
	pool.mu.Lock()
	pending, granted = pool.pendingDemands, pool.grantedDemands
	idle := len(pool.active.idle)
	pool.mu.Unlock()
	if pending != 0 || granted != 0 || idle != 1 {
		t.Errorf("demand/resource state after execution pending=%d granted=%d idle=%d, want 0/0/1",
			pending, granted, idle)
	}
}

func TestWarmDemandRegistersColdAppAndRevalidatesDonor(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 2)
	for _, appName := range []string{"fn-a", "fn-b"} {
		if err := runInvoke(t, cc, ff, appName, "img-1", 1, "h"); err != nil {
			t.Fatalf("seed %s: %v", appName, err)
		}
		clk.Advance(time.Second)
	}

	selected := cc.pickIdleCandidates(WarmRequest{})
	if len(selected) != 2 || selected[0].pool.name != "fn-a" {
		t.Fatalf("initial donor snapshot = %+v, want A then B", selected)
	}
	notify := cc.warmAdmissionSnapshot().notify
	demandA := cc.beginAppDemand("fn-a", 1)
	defer demandA.Release()
	select {
	case <-notify:
	default:
		t.Fatal("new demand did not signal admission waiters to re-evaluate")
	}

	loser := cc.reserveIdleCandidates(context.Background(), WarmRequest{}, selected)
	if loser == nil {
		t.Fatal("stale donor snapshot made no progress using B")
	}
	defer loser.Release()
	if got := permitCandidate(t, loser); got != mustIdle(t, cc.poolFor("fn-b", 1), ff.allContainers()[1]) {
		t.Fatalf("revalidated donor = %p, want B's idle replica", got)
	}
	if got := pcReservedBy(selected[0].pool, selected[0].pc); got != nil {
		t.Fatalf("newly demanded A's last idle was reserved by %p", got)
	}

	coldDemand := cc.beginAppDemand("fn-cold", 3)
	defer coldDemand.Release()
	coldPool := cc.poolFor("fn-cold", 3)
	coldPool.mu.Lock()
	coldPending, coldCapacity := coldPool.pendingDemands, coldPool.max
	coldPool.mu.Unlock()
	if coldPending != 1 || coldCapacity != 3 {
		t.Fatalf("cold app demand = pending %d, capacity %d; want 1 and 3",
			coldPending, coldCapacity)
	}
}

func TestWarmDemandRegistrationReleasesAfterPoolRemovalAndClose(t *testing.T) {
	for _, mode := range []string{"remove", "close"} {
		t.Run(mode, func(t *testing.T) {
			cc, ff := newTestCache()
			setWarm(cc, 1)
			if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
				t.Fatalf("seed app: %v", err)
			}
			pool := cc.poolFor("fn-a", 1)
			demand := beginTestDemand(cc, "fn-a")
			if mode == "remove" {
				cc.removeApp("fn-a")
			} else {
				cc.close()
			}
			demand.Release()
			demand.Release()
			pool.mu.Lock()
			got := pool.pendingDemands
			pool.mu.Unlock()
			if got != 0 {
				t.Fatalf("active demands after %s and repeated release = %d, want 0",
					mode, got)
			}
		})
	}
}

func TestWarmAdmissionMakesProgressWithUndersizedActiveBudget(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 2)
	for _, appName := range []string{"fn-a", "fn-b"} {
		if err := runInvoke(t, cc, ff, appName, "img-1", 1, "h"); err != nil {
			t.Fatalf("seed %s: %v", appName, err)
		}
		clk.Advance(time.Second)
	}
	demandA := beginTestDemand(cc, "fn-a")
	demandB := beginTestDemand(cc, "fn-b")
	defer demandA.Release()
	defer demandB.Release()

	var requestDemands []WarmDemandRegistration
	defer func() {
		for _, demand := range requestDemands {
			demand.Release()
		}
	}()
	var donors []string
	for i := range 6 {
		appName := fmt.Sprintf("fn-request-%d", i)
		permit, err := cc.reserveWarmFor(context.Background(),
			WarmRequest{App: appName, Image: "img-1"})
		if err != nil {
			t.Fatalf("reserve %s: %v", appName, err)
		}
		donors = append(donors, permit.pool.name)
		err = cc.execute(WithWarmPermit(context.Background(), permit),
			appName, "img-1", 1, ff.start(), "h", []byte(`{}`), nil)
		permit.Release()
		if err != nil {
			t.Fatalf("execute %s: %v", appName, err)
		}
		if got := warmCount(cc); got != 2 {
			t.Fatalf("warmCount after %s = %d, want hard bound 2", appName, got)
		}
		requestDemands = append(requestDemands, beginTestDemand(cc, appName))
		clk.Advance(time.Second)
	}
	if got, want := ff.count(), 8; got != want {
		t.Fatalf("creations after six bounded requests = %d, want %d", got, want)
	}
	wantDonors := []string{
		"fn-a", "fn-b",
		"fn-request-0", "fn-request-1", "fn-request-2", "fn-request-3",
	}
	if fmt.Sprint(donors) != fmt.Sprint(wantDonors) {
		t.Fatalf("oldest protected-donor fallback sequence = %v, want %v",
			donors, wantDonors)
	}
}

// With N continuously eligible apps, app turns rotate after each protected grant,
// so every app is granted within at most N grant opportunities. Each transition
// below releases the sole protected donor before the next grant is accepted.
func TestWarmAdmissionFairTurnBoundWithConcurrentUndersizedBudget(t *testing.T) {
	const n = 3
	apps := []string{"request-a", "request-b", "request-c"}
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "protected-donor", "img-1", 1, "handler"); err != nil {
		t.Fatalf("seed protected donor: %v", err)
	}
	donorDemand := beginTestDemand(cc, "protected-donor")
	defer donorDemand.Release()

	demands := make(map[string]*appWarmDemandRegistration, n)
	for _, appName := range apps {
		demands[appName] = cc.beginAppDemand(appName, 1).(*appWarmDemandRegistration)
	}
	defer func() {
		for _, demand := range demands {
			demand.Release()
		}
	}()

	start := make(chan struct{})
	enrolled := make(chan string, n)
	for _, appName := range apps {
		appName := appName
		go func() {
			<-start
			demand := demands[appName]
			demand.tryWarmTurn()
			demand.releaseWarmTurnAttempt()
			enrolled <- appName
		}()
	}
	close(start)
	enrolledApps := map[string]bool{}
	for len(enrolledApps) < n {
		select {
		case appName := <-enrolled:
			enrolledApps[appName] = true
		case <-time.After(regressionGuardLimit(t)):
			t.Fatal("concurrent app registrations did not reach the fair-turn queue")
		}
	}

	grants := make(chan fairWarmGrant, n)
	blocked := make(chan string, n*2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for _, appName := range apps {
		appName := appName
		go func() {
			demand := demands[appName]
			req := WarmRequest{App: appName, Image: "img-request"}
			warmCtx := WithWarmDemandRegistration(ctx, demand)
			reportedBlocked := false
			for {
				permit, notify, err := cc.tryReserveWarmFor(warmCtx, req)
				if err != nil {
					return
				}
				if permit != nil {
					grants <- fairWarmGrant{app: appName, permit: permit}
					return
				}
				if !reportedBlocked {
					blocked <- appName
					reportedBlocked = true
				}
				select {
				case <-notify:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	first := waitFairGrant(t, grants)
	waitingApps := map[string]bool{}
	for len(waitingApps) < n-1 {
		select {
		case appName := <-blocked:
			if appName != first.app {
				waitingApps[appName] = true
			}
		case <-time.After(regressionGuardLimit(t)):
			t.Fatalf("only %d other apps reached protected-donor admission while %s held the permit",
				len(waitingApps), first.app)
		}
	}

	seen := map[string]int{first.app: 1}
	first.permit.Release()
	for opportunity := 2; opportunity <= n; opportunity++ {
		next := waitFairGrant(t, grants)
		seen[next.app]++
		next.permit.Release()
	}

	for _, appName := range apps {
		if got := seen[appName]; got != 1 {
			t.Errorf("protected-donor grants for %s within %d opportunities = %d, want exactly 1; sequence counts: %v",
				appName, n, got, seen)
		}
	}
}

func waitFairGrant(t *testing.T, grants <-chan fairWarmGrant) fairWarmGrant {
	t.Helper()
	select {
	case got := <-grants:
		return got
	case <-time.After(regressionGuardLimit(t)):
		t.Fatal("no protected-donor grant before the test deadlock guard")
		return fairWarmGrant{}
	}
}

func TestWarmAdmissionTurnRotatesAfterProtectedGrant(t *testing.T) {
	clock := newFakeClock()
	cache, factory := newManagedCache(clock, time.Hour)
	setWarm(cache, 3)
	donorApps := []string{"donor-a", "donor-b", "donor-c"}
	for _, appName := range donorApps {
		if err := runInvoke(t, cache, factory, appName, "img-old", 1, "h"); err != nil {
			t.Fatalf("seed %s: %v", appName, err)
		}
		clock.Advance(time.Second)
	}
	donorDemands := make([]WarmDemandRegistration, 0, len(donorApps))
	for _, appName := range donorApps {
		donorDemands = append(donorDemands, beginTestDemand(cache, appName))
	}
	defer func() {
		for _, demand := range donorDemands {
			demand.Release()
		}
	}()

	type waitingRequest struct {
		app    string
		demand *appWarmDemandRegistration
	}
	requests := []waitingRequest{
		{"request-a", cache.beginAppDemand("request-a", 1).(*appWarmDemandRegistration)},
		{"request-a", cache.beginAppDemand("request-a", 1).(*appWarmDemandRegistration)},
		{"request-b", cache.beginAppDemand("request-b", 1).(*appWarmDemandRegistration)},
		{"request-b", cache.beginAppDemand("request-b", 1).(*appWarmDemandRegistration)},
		{"request-c", cache.beginAppDemand("request-c", 1).(*appWarmDemandRegistration)},
		{"request-c", cache.beginAppDemand("request-c", 1).(*appWarmDemandRegistration)},
	}
	defer func() {
		for _, request := range requests {
			request.demand.Release()
		}
	}()

	for _, request := range requests {
		if request.demand.tryWarmTurn() {
			request.demand.releaseWarmTurnAttempt()
		}
	}

	try := func(request waitingRequest) (*WarmPermit, <-chan struct{}, error) {
		ctx := WithWarmDemandRegistration(context.Background(), request.demand)
		return cache.tryReserveWarmFor(ctx, WarmRequest{
			App: request.app, Image: "img-new",
		})
	}
	grant := func(request waitingRequest) *WarmPermit {
		t.Helper()
		permit, _, err := try(request)
		if err != nil || permit == nil {
			t.Fatalf("%s turn = (%v, %v), want a protected donor permit",
				request.app, permit, err)
		}
		return permit
	}
	refuse := func(request waitingRequest) {
		t.Helper()
		permit, notify, err := try(request)
		if permit != nil {
			permit.Release()
			t.Fatalf("non-head %s request received a protected donor",
				request.app)
		}
		if err != nil || notify == nil {
			t.Fatalf("non-head %s request = (%v, %v), want a wait token",
				request.app, notify, err)
		}
	}

	turns := []struct {
		head, follower int
	}{
		{head: 0, follower: 1},
		{head: 2, follower: 3},
		{head: 4, follower: 5},
		{head: 1, follower: 0},
		{head: 3, follower: 2},
		{head: 5, follower: 4},
	}
	for opportunity, turn := range turns {
		permit := grant(requests[turn.head])
		refuse(requests[turn.follower])
		if got := warmCount(cache); got != 3 {
			t.Errorf("warm count at turn %d = %d, want 3",
				opportunity+1, got)
		}
		permit.Release()
		requests[turn.head].demand.Admit()
		requests[turn.head].demand.Release()
	}

	if got := factory.count(); got != 3 {
		t.Errorf("cold creations during turn arbitration = %d, want 3",
			got)
	}
	if got := warmCount(cache); got != 3 {
		t.Errorf("warm count after turn arbitration = %d, want 3", got)
	}
	for _, container := range factory.allContainers() {
		if reasons := container.reasons(); len(reasons) != 0 {
			t.Errorf("turn arbitration eviction = %v, want none", reasons)
		}
	}
}

func TestWarmAdmissionFreeSlotReleasesQueuedProtectedTurn(t *testing.T) {
	cache, _ := newTestCache()
	setWarm(cache, 2)
	first := beginTestDemand(cache, "request-a").(*appWarmDemandRegistration)
	second := beginTestDemand(cache, "request-b").(*appWarmDemandRegistration)
	defer first.Release()
	defer second.Release()

	if !first.tryWarmTurn() {
		t.Fatal("first app failed to enter the initial turn")
	}
	first.releaseWarmTurnAttempt()
	if second.tryWarmTurn() {
		second.releaseWarmTurnAttempt()
		t.Fatal("second app received a turn before the first admission")
	}

	ctx := WithWarmDemandRegistration(context.Background(), first)
	permit, err := cache.reserveWarmFor(ctx,
		WarmRequest{App: "request-a", Image: "img-a"})
	if err != nil || permit == nil || permit.candidate != nil {
		if permit != nil {
			permit.Release()
		}
		t.Fatalf("free warm slot admission = (%v, %v), want a counted permit",
			permit, err)
	}
	permit.Release()

	if !second.tryWarmTurn() {
		t.Fatal("next app did not receive the turn after counted admission")
	}
	second.releaseWarmTurnAttempt()
	if got := warmCount(cache); got != 0 {
		t.Errorf("warm count after releasing counted permit = %d, want 0", got)
	}
}

func TestWarmAdmissionFairProgressTenAppsBudgetEight(t *testing.T) {
	const appCount, warmBudget = 10, 8
	appNames := make([]string, appCount)
	clock := newFakeClock()
	cache, factory := newManagedCache(clock, time.Hour)
	setWarm(cache, warmBudget)
	for i := 0; i < warmBudget; i++ {
		appNames[i] = fmt.Sprintf("fn-%02d", i)
		if err := runInvoke(t, cache, factory, appNames[i], "img-old", 1, "h"); err != nil {
			t.Fatalf("seed %s: %v", appNames[i], err)
		}
		clock.Advance(time.Second)
	}
	for i := warmBudget; i < appCount; i++ {
		appNames[i] = fmt.Sprintf("fn-%02d", i)
	}

	type appGrant struct {
		app     string
		permit  *WarmPermit
		release chan struct{}
		err     error
	}
	grants := make(chan appGrant, appCount)
	blocked := make(chan string, appCount)
	done := make(chan struct{}, appCount)
	waitCounts := make([]atomic.Int64, appCount)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for i, appName := range appNames {
		i := i
		appName := appName
		demand := cache.beginAppDemand(appName, 1)
		go func() {
			defer demand.Release()
			warmCtx := WithWarmDemandRegistration(ctx, demand)
			req := WarmRequest{App: appName, Image: "img-new"}
			reportedBlocked := false
			for {
				permit, notify, err := cache.tryReserveWarmFor(warmCtx, req)
				if err != nil {
					grants <- appGrant{app: appName, err: err}
					done <- struct{}{}
					return
				}
				if permit != nil {
					release := make(chan struct{})
					grants <- appGrant{
						app: appName, permit: permit, release: release,
					}
					<-release
					permit.Release()
					done <- struct{}{}
					return
				}
				waitCounts[i].Add(1)
				if !reportedBlocked {
					reportedBlocked = true
					blocked <- appName
				}
				select {
				case <-notify:
				case <-ctx.Done():
					done <- struct{}{}
					return
				}
			}
		}()
	}

	granted := make(map[string]appGrant, appCount)
	initialGrants := make([]appGrant, 0, warmBudget)
	maxWarmCount := warmCount(cache)
	for len(granted) < warmBudget {
		select {
		case result := <-grants:
			if result.err != nil {
				t.Fatalf("admission for %s: %v", result.app, result.err)
			}
			if result.permit == nil || result.permit.pool == nil {
				t.Fatalf("admission for %s has no donor permit", result.app)
			}
			if _, duplicate := granted[result.app]; duplicate {
				t.Fatalf("app %s received two grants before each app's first grant", result.app)
			}
			granted[result.app] = result
			initialGrants = append(initialGrants, result)
			if got := warmCount(cache); got > maxWarmCount {
				maxWarmCount = got
			}
		case <-time.After(regressionGuardLimit(t)):
			t.Fatalf("received %d grants before the first capacity turnover",
				len(granted))
		}
	}

	blockedApps := make(map[string]bool, appCount-warmBudget)
	for len(blockedApps) < appCount-warmBudget {
		select {
		case appName := <-blocked:
			if _, alreadyGranted := granted[appName]; !alreadyGranted {
				blockedApps[appName] = true
			}
		case <-time.After(regressionGuardLimit(t)):
			t.Fatalf("only %d apps reached the full-budget wait", len(blockedApps))
		}
	}

	released := make(map[string]bool, appCount)
	for opportunity := warmBudget; opportunity < appCount; opportunity++ {
		first := initialGrants[opportunity-warmBudget]
		close(first.release)
		released[first.app] = true
		select {
		case result := <-grants:
			if result.err != nil {
				t.Fatalf("grant opportunity %d for %s: %v",
					opportunity+1, result.app, result.err)
			}
			if result.permit == nil {
				t.Fatalf("grant opportunity %d for %s returned no permit",
					opportunity+1, result.app)
			}
			if _, duplicate := granted[result.app]; duplicate {
				t.Fatalf("app %s received a second grant before every app received one",
					result.app)
			}
			granted[result.app] = result
			if got := warmCount(cache); got > maxWarmCount {
				maxWarmCount = got
			}
		case <-time.After(regressionGuardLimit(t)):
			t.Fatalf("no additional app received grant %d within the capacity opportunity bound",
				opportunity+1)
		}
	}

	for _, appName := range appNames {
		if _, ok := granted[appName]; !ok {
			t.Errorf("app %s had no warm admission grant within %d opportunities",
				appName, appCount)
		}
	}
	for _, result := range granted {
		if !released[result.app] {
			close(result.release)
		}
	}
	for range appCount {
		select {
		case <-done:
		case <-time.After(regressionGuardLimit(t)):
			t.Fatal("warm admission workers did not release all demand")
		}
	}

	if got := warmCount(cache); got != warmBudget {
		t.Errorf("final warm count = %d, want %d", got, warmBudget)
	}
	if maxWarmCount != warmBudget {
		t.Errorf("maximum warm count = %d, want hard bound %d",
			maxWarmCount, warmBudget)
	}
	if got := factory.count(); got != warmBudget {
		t.Errorf("cold creations = %d, want only the %d seeded replicas",
			got, warmBudget)
	}
	grantCounts := make(map[string]int, appCount)
	waitEvidence := make(map[string]int64, appCount)
	distribution := make(map[string]int, appCount)
	for i, appName := range appNames {
		grantCounts[appName] = 1
		waitEvidence[appName] = waitCounts[i].Load()
		pool := cache.poolFor(appName, 1)
		pool.mu.Lock()
		pending := pool.pendingDemands
		idle := 0
		if pool.active != nil {
			idle = len(pool.active.idle)
		}
		pool.mu.Unlock()
		if pending != 0 {
			t.Errorf("%s pending demand after completion = %d, want 0",
				appName, pending)
		}
		distribution[appName] = idle
	}
	t.Logf("grants=%v waits=%v distribution=%v warm=%d cold=%d evictions=0 maxConcurrency=0",
		grantCounts, waitEvidence, distribution, warmCount(cache),
		factory.count()-warmBudget)
	for i := 0; i < warmBudget; i++ {
		container := factory.allContainers()[i]
		if reasons := container.reasons(); len(reasons) != 0 {
			t.Errorf("seeded %s confirmed eviction = %v, want none",
				appNames[i], reasons)
		}
	}
}

func TestWarmAdmissionSpareCapacityAllowsTwoReplicasPerApp(t *testing.T) {
	const appCount, perApp, warmBudget = 10, 2, 20
	cache, factory := newTestCache()
	setWarm(cache, warmBudget)
	started := make(chan struct{}, warmBudget)
	releaseStarts := make(chan struct{})
	factory.build = func() *fakeContainer {
		started <- struct{}{}
		<-releaseStarts
		return &fakeContainer{}
	}

	type acquireResult struct {
		app   string
		lease *containerLease
		err   error
	}
	results := make(chan acquireResult, warmBudget)
	appNames := make([]string, appCount)
	for appIndex := range appCount {
		appName := fmt.Sprintf("spare-%02d", appIndex)
		appNames[appIndex] = appName
		for range perApp {
			go func() {
				lease, err := cache.acquire(
					context.Background(), appName, "img-1", perApp, factory.start())
				results <- acquireResult{app: appName, lease: lease, err: err}
			}()
		}
	}

	for i := 0; i < warmBudget; i++ {
		waitRegressionSignal(t, started, fmt.Sprintf("cold create %d", i+1))
	}
	if got := warmCount(cache); got != warmBudget {
		t.Fatalf("warm count at parallel cold-start barrier = %d, want %d",
			got, warmBudget)
	}
	factory.mu.Lock()
	maxConcurrentCreates := factory.inside
	factory.mu.Unlock()
	if maxConcurrentCreates != warmBudget {
		t.Fatalf("concurrent creates at barrier = %d, want %d",
			maxConcurrentCreates, warmBudget)
	}

	close(releaseStarts)
	leases := make([]*containerLease, 0, warmBudget)
	for i := 0; i < warmBudget; i++ {
		result := <-results
		if result.err != nil {
			t.Fatalf("acquire %s: %v", result.app, result.err)
		}
		leases = append(leases, result.lease)
	}
	for _, lease := range leases {
		lease.release()
	}

	distribution := make(map[string]int, appCount)
	for _, appName := range appNames {
		pool := cache.poolFor(appName, perApp)
		if got := regressionIdleCount(pool); got != perApp {
			t.Errorf("%s idle replicas = %d, want %d", appName, got, perApp)
		}
		distribution[appName] = regressionIdleCount(pool)
	}
	if got := factory.count(); got != warmBudget {
		t.Errorf("cold creations = %d, want %d", got, warmBudget)
	}
	if got := warmCount(cache); got != warmBudget {
		t.Errorf("final warm count = %d, want %d", got, warmBudget)
	}
	for _, container := range factory.allContainers() {
		if reasons := container.reasons(); len(reasons) != 0 {
			t.Errorf("parallel cold-start eviction = %v, want none", reasons)
		}
	}
	t.Logf("cold convergence: creates=%d maxConcurrentCreates=%d warm=%d distribution=%v evictions=0",
		factory.count(), maxConcurrentCreates, warmCount(cache), distribution)
}

func TestWarmCapacityFollowsChangingWorkloadDistribution(t *testing.T) {
	const initialApps = 10
	clock := newFakeClock()
	cache, factory := newManagedCache(clock, time.Hour)
	setWarm(cache, initialApps)
	for i := 0; i < initialApps; i++ {
		appName := fmt.Sprintf("fn-%02d", i)
		if err := runInvoke(t, cache, factory, appName, "img-1", 1, "h"); err != nil {
			t.Fatalf("seed %s: %v", appName, err)
		}
		clock.Advance(time.Second)
	}
	if got := factory.count(); got != initialApps {
		t.Fatalf("initial cold creates = %d, want %d", got, initialApps)
	}
	if got := warmCount(cache); got != initialApps {
		t.Fatalf("initial warm count = %d, want %d", got, initialApps)
	}

	activeDemands := []WarmDemandRegistration{
		beginTestDemand(cache, "fn-00"),
		beginTestDemand(cache, "fn-01"),
	}
	defer func() {
		for _, demand := range activeDemands {
			demand.Release()
		}
	}()

	createdApps := []string{"new-00", "new-01"}
	for _, appName := range createdApps {
		demand := cache.beginAppDemand(appName, 1)
		request := WarmRequest{App: appName, Image: "img-1", Concurrency: 1}
		permit, err := cache.reserveWarmFor(context.Background(), request)
		if err != nil {
			demand.Release()
			t.Fatalf("reserve %s: %v", appName, err)
		}
		candidate := regressionCandidate(permit)
		if candidate == nil {
			permit.Release()
			demand.Release()
			t.Fatalf("%s received no donor candidate", appName)
		}
		if candidate.c == factory.allContainers()[0] ||
			candidate.c == factory.allContainers()[1] {
			permit.Release()
			demand.Release()
			t.Fatalf("%s selected an active app's replica", appName)
		}
		demand.Admit()
		if err := cache.execute(WithWarmPermit(context.Background(), permit),
			appName, "img-1", 1, factory.start(), "h", []byte(`{}`), nil); err != nil {
			demand.Release()
			t.Fatalf("execute %s: %v", appName, err)
		}
		permit.Release()
		demand.Release()
		clock.Advance(time.Second)
		if got := warmCount(cache); got != initialApps {
			t.Errorf("warm count after %s = %d, want %d", appName, got, initialApps)
		}
	}

	distribution := make(map[string]int, initialApps+len(createdApps))
	for i := 0; i < initialApps; i++ {
		appName := fmt.Sprintf("fn-%02d", i)
		distribution[appName] = regressionIdleCount(cache.poolFor(appName, 1))
	}
	for _, appName := range createdApps {
		distribution[appName] = regressionIdleCount(cache.poolFor(appName, 1))
	}
	for _, appName := range []string{"fn-00", "fn-01", "new-00", "new-01"} {
		if got := distribution[appName]; got != 1 {
			t.Errorf("%s protected/active replicas = %d, want 1",
				appName, got)
		}
	}
	for i := 2; i < initialApps; i++ {
		appName := fmt.Sprintf("fn-%02d", i)
		want := 1
		if i < 4 {
			want = 0
		}
		if got := distribution[appName]; got != want {
			t.Errorf("%s replicas after redistribution = %d, want %d",
				appName, got, want)
		}
	}
	if got, want := factory.count(), initialApps+len(createdApps); got != want {
		t.Errorf("cold creations after redistribution = %d, want %d", got, want)
	}
	evictions := 0
	for _, container := range factory.allContainers() {
		if reasons := container.reasons(); len(reasons) > 0 {
			if len(reasons) != 1 || reasons[0] != reasonWarmEviction {
				t.Errorf("unexpected removal reason %v", reasons)
			}
			if container.removalConfirmed() {
				evictions++
			}
		}
	}
	if evictions != len(createdApps) {
		t.Errorf("confirmed inactive-donor evictions = %d, want %d",
			evictions, len(createdApps))
	}
	if got := warmCount(cache); got != initialApps {
		t.Errorf("final warm count = %d, want %d", got, initialApps)
	}
	t.Logf("distribution transition: initial={10 apps:1 each} final=%v grants=2 cold=2 confirmedEvictions=%d warm=%d",
		distribution, evictions, warmCount(cache))
}

// TestImplSurplusDonorPreferredOverActiveLastIdle pins demand-aware donor
// selection for B,A,A/C: B's active last idle is older than A's two replicas,
// but A has a surplus replica, so C reserves and evicts A's older surplus
// replica while B and A's younger replica survive.
func TestImplSurplusDonorPreferredOverActiveLastIdle(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 3)

	if err := runInvoke(t, cc, ff, "fn-b", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed B: %v", err)
	}
	bContainer := ff.allContainers()[0]
	clk.Advance(time.Second)

	leasesB := make([]*containerLease, 0, 2)
	for i := 0; i < 2; i++ {
		l, err := cc.acquire(context.Background(), "fn-a", "img-1", 2, ff.start())
		if err != nil {
			t.Fatalf("acquire A %d: %v", i, err)
		}
		leasesB = append(leasesB, l)
	}
	leasesB[0].release()
	clk.Advance(time.Second)
	leasesB[1].release()

	demandB := beginTestDemand(cc, "fn-b")
	demandA := beginTestDemand(cc, "fn-a")
	defer demandB.Release()
	defer demandA.Release()

	aContainers := ff.allContainers()[1:]
	if len(aContainers) != 2 {
		t.Fatalf("A containers = %d, want 2", len(aContainers))
	}
	aOlder, aYounger := aContainers[0], aContainers[1]
	if got := warmCount(cc); got != 3 {
		t.Fatalf("warmCount before C = %d, want 3", got)
	}
	poolA := cc.poolFor("fn-a", 2)
	poolB := cc.poolFor("fn-b", 1)
	bIdle := mustIdle(t, poolB, bContainer)
	aYoungerIdle := mustIdle(t, poolA, aYounger)

	permit, err := cc.reserveWarmFor(context.Background(),
		WarmRequest{App: "fn-c", Image: "img-1"})
	if err != nil {
		t.Fatalf("C reserve: %v", err)
	}
	defer permit.Release()
	cand := regressionCandidate(permit)
	if cand == nil || cand.c != aOlder {
		t.Fatalf("C donor = %v, want A's older surplus replica %p (B = %p, older B idle = %p)",
			cand, aOlder, bContainer, bIdle)
	}
	if got := pcReservedBy(poolB, bIdle); got != nil {
		t.Errorf("B's active last idle reserved by %p, want nil", got)
	}
	if got := pcReservedBy(poolA, aYoungerIdle); got != nil {
		t.Errorf("A's younger replica reserved by %p, want nil", got)
	}

	if err := cc.execute(WithWarmPermit(context.Background(), permit),
		"fn-c", "img-1", 1, ff.start(), "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("C execute: %v", err)
	}
	if got := aOlder.reasons(); len(got) != 1 || got[0] != reasonWarmEviction {
		t.Errorf("A older surplus reasons = %v, want [%s]", got, reasonWarmEviction)
	}
	if got := bContainer.reasons(); len(got) != 0 {
		t.Errorf("B's active last idle was evicted: %v", got)
	}
	if got := aYounger.reasons(); len(got) != 0 {
		t.Errorf("A's younger replica was evicted: %v", got)
	}
	if got := warmCount(cc); got != 3 {
		t.Errorf("warmCount after C replacement = %d, want 3", got)
	}
	if err := runInvoke(t, cc, ff, "fn-b", "img-1", 1, "h"); err != nil {
		t.Fatalf("B reuse: %v", err)
	}
	if got := bContainer.calls(); got != 2 {
		t.Errorf("B surviving container calls = %d, want 2", got)
	}
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 2, "h"); err != nil {
		t.Fatalf("A reuse: %v", err)
	}
	if got := aYounger.calls(); got != 1 {
		t.Errorf("A surviving younger replica calls = %d, want 1", got)
	}
}

// TestImplInactiveLastIdleDonorPreferredOverActiveLastIdle pins that a single
// replica from an inactive app is an eligible donor even when it is younger
// than an active app's protected last idle replica.
func TestImplInactiveLastIdleDonorPreferredOverActiveLastIdle(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 3)

	if err := runInvoke(t, cc, ff, "fn-b", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed B: %v", err)
	}
	bContainer := ff.allContainers()[0]
	clk.Advance(time.Second)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed A: %v", err)
	}
	aContainer := ff.allContainers()[1]
	demandB := beginTestDemand(cc, "fn-b")
	defer demandB.Release()
	// A has no live demand, so its single replica is eligible. B has live
	// demand and its (older) single replica is protected.

	// Fill the third slot with an active C replica so the bound is reached
	// without changing the B/A donor choice.
	clk.Advance(time.Second)
	if err := runInvoke(t, cc, ff, "fn-c", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed C: %v", err)
	}
	cContainer := ff.allContainers()[2]
	demandC := beginTestDemand(cc, "fn-c")
	defer demandC.Release()

	permit, err := cc.reserveWarmFor(context.Background(),
		WarmRequest{App: "fn-d", Image: "img-1"})
	if err != nil {
		t.Fatalf("D reserve: %v", err)
	}
	defer permit.Release()
	cand := regressionCandidate(permit)
	if cand == nil || cand.c != aContainer {
		t.Fatalf("D donor = %v, want inactive A %p (active B = %p, C = %p)",
			cand, aContainer, bContainer, cContainer)
	}
}

// TestImplActiveLastIdlesProtectButDoNotDeadlock pins the bounded fallback:
// when every pool has a single active replica and the budget is full, an
// admission still chooses the oldest idle donor instead of blocking forever,
// and the bound is never exceeded.
func TestImplActiveLastIdlesProtectButDoNotDeadlock(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 2)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed A: %v", err)
	}
	aContainer := ff.allContainers()[0]
	clk.Advance(time.Second)
	if err := runInvoke(t, cc, ff, "fn-b", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed B: %v", err)
	}
	demandA := beginTestDemand(cc, "fn-a")
	demandB := beginTestDemand(cc, "fn-b")
	defer demandA.Release()
	defer demandB.Release()
	permit, err := cc.reserveWarmFor(context.Background(),
		WarmRequest{App: "fn-c", Image: "img-1"})
	if err != nil {
		t.Fatalf("C reserve: %v", err)
	}
	defer permit.Release()
	cand := regressionCandidate(permit)
	if cand == nil || cand.c != aContainer {
		t.Fatalf("C donor = %v, want oldest fallback A %p", cand, aContainer)
	}
}

// TestImplBelowBoundReuseNeverStealsCrossAppIdle pins that below-bound
// reuse-first only reserves a compatible idle replica; when none exists it
// takes a counted permit rather than reserving another app's idle container.
func TestImplBelowBoundReuseNeverStealsCrossAppIdle(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 3)
	if err := runInvoke(t, cc, ff, "fn-b", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed B: %v", err)
	}
	poolB := cc.poolFor("fn-b", 1)
	bIdle := mustIdle(t, poolB, ff.allContainers()[0])

	permit, err := cc.reserveWarmFor(context.Background(),
		WarmRequest{App: "fn-a", Image: "img-1"})
	if err != nil {
		t.Fatalf("A below-bound reserve: %v", err)
	}
	defer permit.Release()
	if cand := regressionCandidate(permit); cand != nil {
		t.Fatalf("below-bound A reserved cross-app candidate %v, want counted-only", cand)
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount after A counted admission = %d, want 2", got)
	}
	if got := pcReservedBy(poolB, bIdle); got != nil {
		t.Fatalf("B idle reserved by %p, want nil", got)
	}
}

func TestTryWarmAdmissionCapturesCapacityNotificationBeforeProbe(t *testing.T) {
	cc, _ := newTestCache()
	setWarm(cc, 1)
	cc.warmMu.Lock()
	cc.warmCount = 1
	cc.warmMu.Unlock()
	snapshot := cc.warmAdmissionSnapshot()
	if !snapshot.bounded || snapshot.belowBound || snapshot.notify == nil {
		t.Fatalf("warm admission snapshot = %+v, want a full budget and token",
			snapshot)
	}
	cc.releaseWarmSlotWithAttachment(false)
	permit, notify, err := cc.tryReserveWarmFromSnapshot(
		context.Background(), WarmRequest{}, snapshot)
	if err != nil {
		t.Fatalf("try reserve warm slot: %v", err)
	}
	if permit != nil || notify == nil {
		t.Fatalf("try reserve = (%v, %v), want a capacity token",
			permit, notify)
	}
	select {
	case <-notify:
	default:
		t.Fatal("release between full-budget observation and return was lost")
	}
}

func TestTryWarmAdmissionReportsClosedCache(t *testing.T) {
	cc, _ := newTestCache()
	setWarm(cc, 1)
	cc.closeWarm()

	permit, notify, err := cc.tryReserveWarmFor(
		context.Background(), WarmRequest{App: "fn"})
	if permit != nil || notify != nil || !errors.Is(err, errPoolClosed) {
		t.Fatalf("try reserve after close = (%v, %v, %v), want closed error",
			permit, notify, err)
	}
}

func TestWarmCandidateCloseRollsBackGrantedDemand(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 1)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed app: %v", err)
	}

	demand := cc.beginAppDemand("fn-a", 1).(*appWarmDemandRegistration)
	defer demand.Release()
	ctx := WithWarmDemandRegistration(context.Background(), demand)
	cc.warmMu.Lock()
	result := make(chan error, 1)
	go func() {
		permit, _, err := cc.tryReserveWarmFromSnapshot(ctx, WarmRequest{
			App: "fn-a", Image: "img-1",
		}, warmAdmissionSnapshot{belowBound: true, bounded: true})
		if permit != nil {
			permit.Release()
		}
		result <- err
	}()

	if !pollUntil(context.Background(), time.Second, func() bool {
		demand.pool.mu.Lock()
		defer demand.pool.mu.Unlock()
		return demand.granted
	}) {
		cc.warmMu.Unlock()
		t.Fatal("candidate reservation did not grant demand")
	}
	cc.warmClosed = true
	cc.warmMu.Unlock()

	if err := <-result; !errors.Is(err, errPoolClosed) {
		t.Fatalf("candidate admission error = %v, want closed-cache error", err)
	}
	demand.pool.mu.Lock()
	pending, granted := demand.pool.pendingDemands, demand.pool.grantedDemands
	demand.pool.mu.Unlock()
	if pending != 1 || granted != 0 {
		t.Fatalf("demand after closed candidate reservation = pending %d granted %d, want 1/0",
			pending, granted)
	}
}

// TestImplTenAppsBudgetTenSustainedReusePressure pins fair steady-state reuse
// at budget 10 with ten apps: repeated demand reuses each app's own replica
// with zero new creates, zero eviction, and the bound held at ten; an
// additional eleventh app at the bound still makes bounded progress without
// exceeding the budget.
func TestImplTenAppsBudgetTenSustainedReusePressure(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 10)
	const apps = 10
	for i := 0; i < apps; i++ {
		if err := runInvoke(t, cc, ff, fmt.Sprintf("fn-%d", i), "img-1", 1, "h"); err != nil {
			t.Fatalf("seed app %d: %v", i, err)
		}
		clk.Advance(time.Second)
	}
	if got := ff.count(); got != apps {
		t.Fatalf("seed creations = %d, want %d", got, apps)
	}
	if got := warmCount(cc); got != apps {
		t.Fatalf("warmCount after seed = %d, want %d", got, apps)
	}
	for round := 0; round < 3; round++ {
		for i := 0; i < apps; i++ {
			if err := runInvoke(t, cc, ff, fmt.Sprintf("fn-%d", i), "img-1", 1, "h"); err != nil {
				t.Fatalf("round %d app %d: %v", round, i, err)
			}
		}
	}
	if got := ff.count(); got != apps {
		t.Errorf("creations after repeated reuse = %d, want %d (own idle reused)", got, apps)
	}
	if got := warmCount(cc); got != apps {
		t.Errorf("warmCount after repeated reuse = %d, want %d", got, apps)
	}
	for _, c := range ff.allContainers() {
		if got := c.reasons(); len(got) != 0 {
			t.Errorf("steady-state replica evicted: %v", got)
		}
		if got := c.calls(); got != 4 {
			t.Errorf("replica calls = %d, want 4 (seed + 3 reuse rounds)", got)
		}
	}

	// Additional demand beyond the ten active apps: no surplus exists, so the
	// bounded fallback must still admit without exceeding the budget.
	extra, err := cc.reserveWarmFor(context.Background(),
		WarmRequest{App: "fn-extra", Image: "img-1"})
	if err != nil {
		t.Fatalf("extra app reserve: %v", err)
	}
	defer extra.Release()
	if cand := regressionCandidate(extra); cand == nil {
		t.Fatal("extra app at bound reserved no donor")
	}
	if got := warmCount(cc); got != apps {
		t.Errorf("warmCount with extra admission = %d, want %d", got, apps)
	}
}

func TestWarmAdmissionTenAppBudgetTenConcurrentSteadyStateNoChurn(t *testing.T) {
	const (
		appCount    = 10
		perApp      = 2
		globalLimit = 8
		deliveries  = 16
		handlers    = 10
	)
	cache, factory := newTestCache()
	setWarm(cache, appCount)
	entered := make(chan struct{}, deliveries*handlers)
	releaseInvokes := make(chan struct{})
	appNames := make([]string, appCount)
	for appIndex := range appCount {
		appName := fmt.Sprintf("steady-%02d", appIndex)
		appNames[appIndex] = appName
		lease, err := cache.acquire(
			context.Background(), appName, "img-1", perApp, factory.start())
		if err != nil {
			t.Fatalf("seed %s: %v", appName, err)
		}
		container := factory.allContainers()[appIndex]
		container.mu.Lock()
		container.entered = entered
		container.release = releaseInvokes
		container.mu.Unlock()
		lease.release()
	}
	competingDemand := make([]WarmDemandRegistration, appCount)
	for appIndex, appName := range appNames {
		competingDemand[appIndex] = cache.beginAppDemand(appName, perApp)
	}
	defer func() {
		for _, demand := range competingDemand {
			demand.Release()
		}
	}()

	type invocation struct {
		appIndex int
		err      error
	}
	total := deliveries * handlers
	firstWave := make(chan struct{})
	remainder := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan invocation, total)
	crossGrants := make(chan string, total)
	globalSlots := make(chan struct{}, globalLimit)
	appSlots := make([]chan struct{}, appCount)
	waitCounts := make([]atomic.Int64, appCount)
	grantCounts := make([]atomic.Int64, appCount)
	activeByApp := make([]atomic.Int32, appCount)
	maxByApp := make([]atomic.Int32, appCount)
	var active, maxActive, maxWarm atomic.Int32

	updateMaximum := func(counter *atomic.Int32, value int32) {
		for previous := counter.Load(); value > previous; previous = counter.Load() {
			if counter.CompareAndSwap(previous, value) {
				return
			}
		}
	}
	for i := range appSlots {
		appSlots[i] = make(chan struct{}, perApp)
	}

	for delivery := 0; delivery < deliveries; delivery++ {
		for handlerIndex := 0; handlerIndex < handlers; handlerIndex++ {
			delivery := delivery
			handlerIndex := handlerIndex
			appIndex := handlerIndex
			appName := appNames[appIndex]
			demand := cache.beginAppDemand(appName, perApp)
			go func() {
				if delivery == 0 && handlerIndex < globalLimit {
					<-firstWave
				} else {
					<-remainder
				}
				for {
					appSlots[appIndex] <- struct{}{}
					globalSlots <- struct{}{}
					warmCtx := WithWarmDemandRegistration(
						context.Background(), demand)
					requestPool := cache.poolFor(appName, perApp)
					requestPool.mu.Lock()
					beforePending, beforeGranted := requestPool.pendingDemands,
						requestPool.grantedDemands
					beforeBusy, beforeCreating := 0, requestPool.creating
					beforeIdle := requestPool.availableIdleCountLocked()
					if requestPool.active != nil {
						beforeBusy = len(requestPool.active.busy)
					}
					requestPool.mu.Unlock()
					permit, notify, err := cache.tryReserveWarmFor(warmCtx,
						WarmRequest{
							App: appName, Image: "img-1",
							Concurrency: perApp,
						})
					updateMaximum(&maxWarm, int32(warmCount(cache)))
					if err != nil {
						<-globalSlots
						<-appSlots[appIndex]
						demand.Release()
						done <- invocation{appIndex: appIndex, err: err}
						return
					}
					if permit == nil && notify != nil {
						waitCounts[appIndex].Add(1)
						<-globalSlots
						<-appSlots[appIndex]
						select {
						case <-notify:
							continue
						case <-ctx.Done():
							demand.Release()
							done <- invocation{
								appIndex: appIndex,
								err:      context.Canceled,
							}
							return
						}
					}
					if permit != nil && permit.pool != nil &&
						permit.pool.name != appName {
						requestPool := cache.poolFor(appName, perApp)
						requestPool.mu.Lock()
						pending, granted := requestPool.pendingDemands,
							requestPool.grantedDemands
						busy, creating := 0, requestPool.creating
						if requestPool.active != nil {
							busy = len(requestPool.active.busy)
						}
						requestPool.mu.Unlock()
						donor := permit.pool
						donor.mu.Lock()
						donorPending := donor.pendingDemands
						donorIdle := donor.availableIdleCountLocked()
						donor.mu.Unlock()
						crossGrants <- fmt.Sprintf(
							"delivery=%d handler=%d request=%s donor=%s beforePending=%d beforeGranted=%d beforeBusy=%d beforeCreating=%d beforeIdle=%d requesterPending=%d requesterGranted=%d requesterBusy=%d requesterCreating=%d donorPending=%d donorIdle=%d",
							delivery, handlerIndex, appName, permit.pool.name,
							beforePending, beforeGranted, beforeBusy,
							beforeCreating, beforeIdle,
							pending, granted, busy, creating, donorPending, donorIdle)
					}
					grantCounts[appIndex].Add(1)
					current := active.Add(1)
					updateMaximum(&maxActive, current)
					updateMaximum(&maxByApp[appIndex],
						activeByApp[appIndex].Add(1))
					err = cache.execute(WithWarmPermit(warmCtx, permit),
						appName, "img-1", perApp, factory.start(),
						"handler", []byte(`{}`), nil)
					active.Add(-1)
					activeByApp[appIndex].Add(-1)
					permit.Release()
					<-globalSlots
					<-appSlots[appIndex]
					demand.Release()
					done <- invocation{appIndex: appIndex, err: err}
					return
				}
			}()
		}
	}
	close(firstWave)

	for i := 0; i < globalLimit; i++ {
		waitRegressionSignal(t, entered,
			fmt.Sprintf("steady-state handler %d to start", i+1))
	}
	if got := active.Load(); got != globalLimit {
		t.Fatalf("running handlers at the parallel barrier = %d, want %d",
			got, globalLimit)
	}
	close(remainder)
	if got := warmCount(cache); got != appCount {
		t.Fatalf("warm count at parallel barrier = %d, want %d", got, appCount)
	}
	if got := factory.count(); got != appCount {
		t.Fatalf("new container creations at parallel barrier = %d, want %d",
			got, appCount)
	}
	close(releaseInvokes)

	perAppExecutions := make([]int, appCount)
	for i := 0; i < total; i++ {
		result := <-done
		if result.err != nil {
			t.Fatalf("delivery handler for %s: %v",
				appNames[result.appIndex], result.err)
		}
		perAppExecutions[result.appIndex]++
	}
	if got := maxActive.Load(); got != globalLimit {
		t.Errorf("maximum concurrent handlers = %d, want %d", got, globalLimit)
	}
	for i, appName := range appNames {
		if got := perAppExecutions[i]; got != deliveries {
			t.Errorf("%s completed handlers = %d, want %d",
				appName, got, deliveries)
		}
		if got := grantCounts[i].Load(); got != deliveries {
			t.Errorf("%s admission grants = %d, want %d",
				appName, got, deliveries)
		}
		if got := maxByApp[i].Load(); got > perApp {
			t.Errorf("%s concurrent handlers = %d, exceeds per-app bound %d",
				appName, got, perApp)
		}
		if got := regressionIdleCount(cache.poolFor(appName, perApp)); got != 1 {
			t.Errorf("%s final warm replicas = %d, want one", appName, got)
		}
		if got := factory.allContainers()[i].calls(); got != deliveries {
			t.Errorf("%s container invocations = %d, want %d",
				appName, got, deliveries)
		}
		pool := cache.poolFor(appName, perApp)
		pool.mu.Lock()
		pending, granted := pool.pendingDemands, pool.grantedDemands
		pool.mu.Unlock()
		if pending != 1 || granted != 0 {
			t.Errorf("%s demand after completion pending=%d granted=%d, want 1/0",
				appName, pending, granted)
		}
	}
	evictions := 0
	for _, container := range factory.allContainers() {
		for _, reason := range container.reasons() {
			if reason == reasonWarmEviction {
				evictions++
			}
		}
	}
	if got := factory.count(); got != appCount {
		t.Errorf("cold creations after steady state = %d, want %d",
			got, appCount)
	}
	if evictions != 0 {
		t.Errorf("confirmed warm evictions = %d, want zero", evictions)
	}
	close(crossGrants)
	for grant := range crossGrants {
		t.Errorf("cross-app steady-state admission: %s", grant)
	}
	if got := warmCount(cache); got != appCount || maxWarm.Load() > appCount {
		t.Errorf("warm accounting final=%d peak=%d, want both <= %d",
			got, maxWarm.Load(), appCount)
	}
	for _, demand := range competingDemand {
		demand.Release()
	}
	for _, appName := range appNames {
		pool := cache.poolFor(appName, perApp)
		pool.mu.Lock()
		pending, granted := pool.pendingDemands, pool.grantedDemands
		pool.mu.Unlock()
		if pending != 0 || granted != 0 {
			t.Errorf("%s demand after workload transition pending=%d granted=%d, want 0/0",
				appName, pending, granted)
		}
	}
	grantEvidence := make([]int64, appCount)
	waitEvidence := make([]int64, appCount)
	for i := range appCount {
		grantEvidence[i] = grantCounts[i].Load()
		waitEvidence[i] = waitCounts[i].Load()
	}
	t.Logf("steady-state grants=%v waits=%v executions=%v warm=%d peakWarm=%d cold=%d evictions=%d maxConcurrent=%d",
		grantEvidence, waitEvidence, perAppExecutions,
		warmCount(cache), maxWarm.Load(), factory.count()-appCount,
		evictions, maxActive.Load())
}

// TestWarmRequesterCapacityCountsOwnMatchingIdle pins that an available
// matching idle container is requester capacity for protected-donor waits, but
// a reserved, mismatched, or absent idle container is not.
func TestWarmRequesterCapacityCountsOwnMatchingIdle(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 2)
	if err := runInvoke(t, cc, ff, "fn-a", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed fn-a: %v", err)
	}
	poolA := cc.poolFor("fn-a", 1)
	req := WarmRequest{App: "fn-a", Image: "img-1", Concurrency: 1}
	if !cc.requesterHasSuitableCapacity(req) {
		t.Fatal("matching idle replica was not requester capacity")
	}
	if cc.requesterHasSuitableCapacity(WarmRequest{
		App: "fn-a", Image: "img-2", Concurrency: 1,
	}) {
		t.Fatal("idle replica for another image counted as requester capacity")
	}

	permit := cc.reserveCompatibleIdleCandidate(context.Background(), req)
	if permit == nil {
		t.Fatal("failed to reserve fn-a's matching idle replica")
	}
	if cc.requesterHasSuitableCapacity(req) {
		permit.Release()
		t.Fatal("exclusively reserved idle replica counted as requester capacity")
	}
	permit.Release()
	if !cc.requesterHasSuitableCapacity(req) {
		t.Fatal("released idle replica did not become requester capacity again")
	}
	if got := warmCount(cc); got != 1 {
		t.Fatalf("warmCount = %d, want 1", got)
	}
	if got := regressionIdleCount(poolA); got != 1 {
		t.Fatalf("fn-a idle replicas = %d, want 1", got)
	}
}

// TestWarmProtectedDonorNotStolenWhenRequesterOwnIdleAvailable reproduces the
// steady-state race deterministically: the requester's own replica is already
// idle when its donor candidate is revalidated, so the protected donor must be
// left untouched and the requester's next admission must reuse its own replica.
func TestWarmProtectedDonorNotStolenWhenRequesterOwnIdleAvailable(t *testing.T) {
	clk := newFakeClock()
	cc, ff := newManagedCache(clk, time.Hour)
	setWarm(cc, 2)
	if err := runInvoke(t, cc, ff, "fn-donor", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed fn-donor: %v", err)
	}
	donorContainer := ff.allContainers()[0]
	clk.Advance(time.Second)
	if err := runInvoke(t, cc, ff, "fn-requester", "img-1", 1, "h"); err != nil {
		t.Fatalf("seed fn-requester: %v", err)
	}
	requesterContainer := ff.allContainers()[1]
	demandDonor := beginTestDemand(cc, "fn-donor")
	defer demandDonor.Release()

	donorPool := cc.poolFor("fn-donor", 1)
	donorIdle := mustIdle(t, donorPool, donorContainer)
	requesterPool := cc.poolFor("fn-requester", 1)
	requesterIdle := mustIdle(t, requesterPool, requesterContainer)

	var donorCandidate *idleCandidate
	for _, candidate := range cc.pickIdleCandidates(WarmRequest{}) {
		if candidate.pool == donorPool {
			donorCandidate = candidate
			break
		}
	}
	if donorCandidate == nil {
		t.Fatal("protected donor candidate missing from donor snapshot")
	}
	if !donorCandidate.protected {
		t.Fatal("donor idle replica was not protected by pending demand")
	}
	req := WarmRequest{App: "fn-requester", Image: "img-1", Concurrency: 1}
	if permit := donorPool.tryReserveDonorCandidate(
		context.Background(), donorCandidate, cc, req,
	); permit != nil {
		permit.Release()
		t.Fatal("protected donor reserved while requester had its own idle replica")
	}
	if got := pcReservedBy(donorPool, donorIdle); got != nil {
		t.Fatalf("protected donor reservedBy = %p, want nil", got)
	}

	permit, notify, err := cc.tryReserveWarmFor(context.Background(), req)
	if err != nil || permit == nil || notify != nil {
		if permit != nil {
			permit.Release()
		}
		t.Fatalf("requester admission = (%v, %v, %v), want its own idle permit",
			permit, notify, err)
	}
	defer permit.Release()
	if got := regressionCandidate(permit); got != requesterIdle {
		t.Fatalf("requester candidate = %v, want own idle %p", got, requesterIdle)
	}
	if got := pcReservedBy(requesterPool, requesterIdle); got != permit {
		t.Fatalf("requester idle reservedBy = %p, want permit %p", got, permit)
	}
	if got := warmCount(cc); got != 2 {
		t.Fatalf("warmCount after own-idle reuse = %d, want 2", got)
	}
	if got := ff.count(); got != 2 {
		t.Fatalf("cold creations after own-idle reuse = %d, want 2", got)
	}
}

// TestWarmBelowBoundCountedAdmissionGrantsOnlyOwnDemandAtomically pins the
// counted-admission handoff: the request's own pending demand becomes granted
// with the counted slot, a foreign pool's demand is untouched, and a failed
// slot claim restores the pending demand and wakes warm waiters.
func TestWarmBelowBoundCountedAdmissionGrantsOnlyOwnDemandAtomically(t *testing.T) {
	t.Run("own demand admitted with counted slot", func(t *testing.T) {
		cc, _ := newTestCache()
		setWarm(cc, 2)
		demand := beginTestDemand(cc, "fn-a")
		defer demand.Release()
		req := WarmRequest{App: "fn-a", Image: "img-1", Concurrency: 1}
		snapshot := cc.warmAdmissionSnapshot()
		if !snapshot.belowBound {
			t.Fatal("snapshot is not below the warm bound")
		}
		permit, notify, err := cc.tryReserveWarmFromSnapshot(
			WithWarmDemandRegistration(context.Background(), demand),
			req, snapshot,
		)
		if err != nil || permit == nil || notify != nil {
			t.Fatalf("counted admission = (%v, %v, %v), want a permit",
				permit, notify, err)
		}
		defer permit.Release()
		if cand := regressionCandidate(permit); cand != nil {
			t.Fatalf("counted admission reserved candidate %v", cand)
		}
		if got := warmCount(cc); got != 1 {
			t.Fatalf("warmCount after counted admission = %d, want 1", got)
		}
		pool := cc.poolFor("fn-a", 1)
		pool.mu.Lock()
		pending, granted := pool.pendingDemands, pool.grantedDemands
		pool.mu.Unlock()
		if pending != 0 || granted != 1 {
			t.Fatalf("demand after counted admission pending=%d granted=%d, want 0/1",
				pending, granted)
		}
	})

	t.Run("foreign pool demand untouched", func(t *testing.T) {
		cc, _ := newTestCache()
		setWarm(cc, 2)
		foreign := beginTestDemand(cc, "fn-b")
		defer foreign.Release()
		req := WarmRequest{App: "fn-a", Image: "img-1", Concurrency: 1}
		snapshot := cc.warmAdmissionSnapshot()
		permit, notify, err := cc.tryReserveWarmFromSnapshot(
			WithWarmDemandRegistration(context.Background(), foreign),
			req, snapshot,
		)
		if err != nil || permit == nil || notify != nil {
			if permit != nil {
				permit.Release()
			}
			t.Fatalf("counted admission = (%v, %v, %v), want a permit",
				permit, notify, err)
		}
		defer permit.Release()
		pool := cc.poolFor("fn-b", 1)
		pool.mu.Lock()
		pending, granted := pool.pendingDemands, pool.grantedDemands
		pool.mu.Unlock()
		if pending != 1 || granted != 0 {
			t.Fatalf("foreign demand after fn-a admission pending=%d granted=%d, want 1/0",
				pending, granted)
		}

		next, err := cc.reserveWarmFor(
			WithWarmDemandRegistration(context.Background(), foreign),
			WarmRequest{App: "fn-a", Image: "img-1", Concurrency: 1},
		)
		if err != nil || next == nil {
			t.Fatalf("second fn-a admission = (%v, %v), want a permit", next, err)
		}
		next.Release()
		pool.mu.Lock()
		pending, granted = pool.pendingDemands, pool.grantedDemands
		pool.mu.Unlock()
		if pending != 1 || granted != 0 {
			t.Fatalf("foreign demand after reserveWarmFor pending=%d granted=%d, want 1/0",
				pending, granted)
		}
	})

	t.Run("slot miss restores pending demand", func(t *testing.T) {
		cc, _ := newTestCache()
		setWarm(cc, 1)
		demand := beginTestDemand(cc, "fn-c")
		defer demand.Release()
		req := WarmRequest{App: "fn-c", Image: "img-1", Concurrency: 1}
		snapshot := cc.warmAdmissionSnapshot()
		if !snapshot.belowBound {
			t.Fatal("snapshot is not below the warm bound")
		}
		cc.warmMu.Lock()
		cc.warmCount = 1
		cc.warmMu.Unlock()

		permit, notify, err := cc.tryReserveWarmFromSnapshot(
			WithWarmDemandRegistration(context.Background(), demand),
			req, snapshot,
		)
		if err != nil || permit != nil || notify == nil {
			if permit != nil {
				permit.Release()
			}
			t.Fatalf("full-budget admission = (%v, %v, %v), want unavailable",
				permit, notify, err)
		}
		pool := cc.poolFor("fn-c", 1)
		pool.mu.Lock()
		pending, granted := pool.pendingDemands, pool.grantedDemands
		pool.mu.Unlock()
		if pending != 1 || granted != 0 {
			t.Fatalf("demand after slot miss pending=%d granted=%d, want 1/0",
				pending, granted)
		}
		select {
		case <-notify:
		default:
			t.Fatal("slot-miss demand rollback did not wake warm waiters")
		}
	})
}

type managerCascadeHarness struct {
	manager         *Manager
	mu              sync.Mutex
	built           map[string][]*fakeContainer
	creations       int
	resolveCalls    map[string]int
	blockingA       *fakeContainer
	aGateEntered    chan struct{}
	aGateRelease    chan struct{}
	aGateArm        atomic.Bool
	gateEnteredOnce sync.Once
}

func newManagerCascadeHarness(t *testing.T) *managerCascadeHarness {
	t.Helper()
	h := &managerCascadeHarness{
		built:        map[string][]*fakeContainer{},
		resolveCalls: map[string]int{},
		aGateEntered: make(chan struct{}),
		aGateRelease: make(chan struct{}),
	}
	h.blockingA = newBlockingContainer(1)
	m := &Manager{
		log:                      testutil.DiscardLogger(),
		maxConcurrentInvocations: 8,
		maxWarmContainers:        3,
		containers:               newContainerCache(),
	}
	setWarm(m.containers, 3)
	m.resolveImageIdentityFn = func(
		ctx context.Context, ref, _ string,
	) (resolvedImage, error) {
		h.mu.Lock()
		h.resolveCalls[ref]++
		h.mu.Unlock()
		if ref == "img-a" && h.aGateArm.Load() {
			h.gateEnteredOnce.Do(func() { close(h.aGateEntered) })
			select {
			case <-h.aGateRelease:
				return resolvedImage{}, fmt.Errorf("image preflight timeout: %w", context.DeadlineExceeded)
			case <-ctx.Done():
				return resolvedImage{}, ctx.Err()
			}
		}
		return resolvedImage{ref: ref, id: "sha256:" + ref, fingerprint: "fp"}, nil
	}
	m.startContainerFn = func(
		_ context.Context, fnName string, _ resolvedImage,
		_ []string, _ app.ResourceLimits, _ RunMeta,
	) (reusableContainer, error) {
		h.mu.Lock()
		defer h.mu.Unlock()
		idx := len(h.built[fnName])
		var c *fakeContainer
		if fnName == "app-a" && idx == 0 {
			c = h.blockingA
		} else {
			c = &fakeContainer{}
		}
		h.built[fnName] = append(h.built[fnName], c)
		h.creations++
		return c, nil
	}
	h.manager = m
	t.Cleanup(func() { _ = m.Close() })
	return h
}

func (h *managerCascadeHarness) container(fnName string, idx int) *fakeContainer {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.built[fnName][idx]
}

func (h *managerCascadeHarness) builtFor(fnName string) []*fakeContainer {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*fakeContainer(nil), h.built[fnName]...)
}

func (h *managerCascadeHarness) resolves(ref string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.resolveCalls[ref]
}

// TestImplManagerCascadePreflightDoesNotHideDonor drives the exact round-3
// cascade through the real Manager and container cache: B's older replicas
// (B and C) are seeded, A1 holds the last slot busy, and A2 is held inside its
// real image preflight. Because preflight precedes admission, A2 holds no
// reservation while B2 runs: B2 reserves its own compatible idle replica (no
// replacement, C survives). Only after A2's preflight fails does A2 return
// pending with no reservation and no creation.
func TestImplManagerCascadePreflightDoesNotHideDonor(t *testing.T) {
	h := newManagerCascadeHarness(t)
	m := h.manager
	ctx := context.Background()
	prepB := &Prepared{Name: "app-b", Image: "img-b", Fingerprint: "fp-b", Concurrency: 2}
	prepC := &Prepared{Name: "app-c", Image: "img-c", Fingerprint: "fp-c", Concurrency: 2}
	prepA := &Prepared{Name: "app-a", Image: "img-a", Fingerprint: "fp-a", Concurrency: 2}

	if err := m.Execute(ctx, prepB, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("seed B: %v", err)
	}
	if err := m.Execute(ctx, prepC, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("seed C: %v", err)
	}
	a1Done := make(chan error, 1)
	go func() {
		a1Done <- m.Execute(ctx, prepA, "h", []byte(`{}`), nil)
	}()
	waitRegressionSignal(t, h.blockingA.entered, "A1 to enter invocation")
	if got := warmCount(m.containers); got != 3 {
		t.Fatalf("warmCount after A1 busy = %d, want 3", got)
	}

	h.aGateArm.Store(true)
	a2Ctx, cancelA2 := context.WithCancel(ctx)
	defer cancelA2()
	a2Done := make(chan error, 1)
	go func() {
		res, err := m.ResolveExecutionImage(a2Ctx, prepA)
		if err != nil {
			a2Done <- err
			return
		}
		permit, err := m.AcquireWarmPermitFor(ctx,
			WarmRequest{App: prepA.Name, Image: prepA.Image})
		if err != nil {
			a2Done <- err
			return
		}
		defer permit.Release()
		execCtx := WithWarmPermit(ctx, permit)
		execCtx = WithExecutionImageResolution(execCtx, res)
		a2Done <- m.Execute(execCtx, prepA, "h", []byte(`{}`), nil)
	}()
	waitRegressionSignal(t, h.aGateEntered, "A2 preflight to block")
	if got := warmCount(m.containers); got != 3 {
		t.Fatalf("warmCount while A2 preflights = %d, want 3", got)
	}
	poolB := m.containers.poolFor(prepB.Name, 2)
	b1 := h.container(prepB.Name, 0)
	bIdle := mustIdle(t, poolB, b1)
	if got := pcReservedBy(poolB, bIdle); got != nil {
		t.Fatalf("B's idle reserved while A2 preflights = %p, want nil", got)
	}

	// B2 runs to completion while A2 is still held in preflight.
	bRes, err := m.ResolveExecutionImage(ctx, prepB)
	if err != nil {
		t.Fatalf("B2 resolve: %v", err)
	}
	bPermit, err := m.AcquireWarmPermitFor(ctx,
		WarmRequest{App: prepB.Name, Image: prepB.Image})
	if err != nil {
		t.Fatalf("B2 admit: %v", err)
	}
	bCtx := WithWarmPermit(ctx, bPermit)
	bCtx = WithExecutionImageResolution(bCtx, bRes)
	if err := m.Execute(bCtx, prepB, "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("B2 execute: %v", err)
	}
	if got := h.creations; got != 3 {
		t.Errorf("creations after B2 = %d, want 3 (B2 reused its own idle)", got)
	}
	if got := b1.calls(); got != 2 {
		t.Errorf("B container calls after B2 = %d, want 2", got)
	}
	c1 := h.container(prepC.Name, 0)
	if got := c1.reasons(); len(got) != 0 {
		t.Errorf("C replica evicted by B2 replacement: %v", got)
	}
	if got := h.resolves(prepB.Image); got != 2 {
		t.Errorf("B image resolves = %d, want 2 (seed + one preflight; Execute reused it)", got)
	}

	close(h.aGateRelease)
	if err := waitRegressionErr(t, a2Done); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("A2 failed preflight = %v, want DeadlineExceeded", err)
	}
	if got := warmCount(m.containers); got != 3 {
		t.Errorf("warmCount after A2 preflight failure = %d, want 3", got)
	}
	if got := h.builtFor(prepA.Name); len(got) != 1 {
		t.Errorf("A creations = %d, want 1 (no A2 create after failed preflight)", len(got))
	}
	if got := h.resolves(prepA.Image); got != 2 {
		t.Errorf("A image resolves = %d, want 2 (seed + A2 preflight, no duplicate Execute inspect)", got)
	}

	close(h.blockingA.release)
	if err := waitRegressionErr(t, a1Done); err != nil {
		t.Fatalf("A1 execute: %v", err)
	}
}

func TestImplProtectedDonorsWaitForRequestersBusyReplica(t *testing.T) {
	h := newManagerCascadeHarness(t)
	m := h.manager
	ctx := context.Background()
	preps := map[string]*Prepared{
		"app-a": {Name: "app-a", Image: "img-a", Fingerprint: "fp-a", Concurrency: 2},
		"app-b": {Name: "app-b", Image: "img-b", Fingerprint: "fp-b", Concurrency: 2},
		"app-c": {Name: "app-c", Image: "img-c", Fingerprint: "fp-c", Concurrency: 2},
	}

	for _, appName := range []string{"app-b", "app-c"} {
		if err := m.Execute(ctx, preps[appName], "h", []byte(`{}`), nil); err != nil {
			t.Fatalf("seed %s: %v", appName, err)
		}
	}
	b1, c1 := h.container("app-b", 0), h.container("app-c", 0)
	b1.mu.Lock()
	b1.release = make(chan struct{})
	b1.entered = make(chan struct{}, 1)
	b1.mu.Unlock()
	c1.mu.Lock()
	c1.release = make(chan struct{})
	c1.entered = make(chan struct{}, 1)
	c1.mu.Unlock()
	demandB := m.BeginWarmDemand(WarmRequest{App: "app-b", Image: "img-b", Concurrency: 2})
	demandC := m.BeginWarmDemand(WarmRequest{App: "app-c", Image: "img-c", Concurrency: 2})
	defer demandB.Release()
	defer demandC.Release()

	demandA1 := m.BeginWarmDemand(WarmRequest{App: "app-a", Image: "img-a", Concurrency: 2})
	demandA1.Admit()
	defer demandA1.Release()
	a1Done := make(chan error, 1)
	go func() {
		a1Done <- m.Execute(ctx, preps["app-a"], "h", []byte(`{}`), nil)
	}()
	waitRegressionSignal(t, h.blockingA.entered, "A1 to enter invocation")

	demandA2 := m.BeginWarmDemand(WarmRequest{App: "app-a", Image: "img-a", Concurrency: 2})
	defer demandA2.Release()
	a2Req := WarmRequest{App: "app-a", Image: "img-a", Concurrency: 2}
	a2Permit, a2Notify, err := m.TryAcquireWarmPermitFor(ctx, a2Req)
	if err != nil {
		t.Fatalf("A2 preclaim admission: %v", err)
	}
	if a2Permit != nil || a2Notify == nil {
		t.Fatalf("A2 admission = (%v, %v), want unavailable with a captured warm notification",
			a2Permit, a2Notify)
	}
	if got := warmCount(m.containers); got != 3 {
		t.Fatalf("warmCount while A2 waits = %d, want 3", got)
	}
	if got := h.creations; got != 3 {
		t.Fatalf("creates while A2 waits = %d, want 3", got)
	}

	bcDone := make(map[string]chan error, 2)
	for _, appName := range []string{"app-b", "app-c"} {
		prep := preps[appName]
		permit, err := m.AcquireWarmPermitFor(ctx,
			WarmRequest{App: prep.Name, Image: prep.Image, Concurrency: prep.Concurrency})
		if err != nil {
			t.Fatalf("%s reuse admission: %v", appName, err)
		}
		if permit == nil || regressionCandidate(permit) == nil {
			t.Fatalf("%s did not reserve its own idle container", appName)
		}
		execCtx := WithWarmPermit(ctx, permit)
		if appName == "app-b" {
			demandB.Admit()
		} else {
			demandC.Admit()
		}
		done := make(chan error, 1)
		bcDone[appName] = done
		go func() {
			done <- m.Execute(execCtx, prep, "h", []byte(`{}`), nil)
		}()
	}
	waitRegressionSignal(t, b1.entered, "B2 to lease B1")
	waitRegressionSignal(t, c1.entered, "C2 to lease C1")

	if got := warmCount(m.containers); got != 3 {
		t.Errorf("warmCount while B2/C2 execute = %d, want 3", got)
	}
	a2Permit, a2Notify, err = m.TryAcquireWarmPermitFor(ctx, a2Req)
	if err != nil || a2Permit != nil || a2Notify == nil {
		t.Fatalf("A2 while B/C execute = (%v, %v, %v), want unavailable with a fresh notification",
			a2Permit, a2Notify, err)
	}

	if got := h.creations; got != 3 {
		t.Errorf("creates after B/C reuse = %d, want 3", got)
	}
	if got := warmCount(m.containers); got != 3 {
		t.Errorf("warmCount after B/C reuse = %d, want 3", got)
	}

	close(h.blockingA.release)
	if err := waitRegressionErr(t, a1Done); err != nil {
		t.Fatalf("A1 execute: %v", err)
	}
	waitRegressionSignal(t, a2Notify, "A1 release to wake A2")
	a2Permit, notify, err := m.TryAcquireWarmPermitFor(ctx, a2Req)
	if err != nil || a2Permit == nil || notify != nil {
		t.Fatalf("A2 admission after A1 release = (%v, %v, %v), want its idle A1 permit",
			a2Permit, notify, err)
	}
	if got := regressionCandidate(a2Permit); got == nil || got.c != h.blockingA {
		t.Fatalf("A2 candidate = %v, want A1 %p", got, h.blockingA)
	}
	demandA2.Admit()
	if err := m.Execute(WithWarmPermit(ctx, a2Permit), preps["app-a"],
		"h", []byte(`{}`), nil); err != nil {
		t.Fatalf("A2 reuse: %v", err)
	}
	close(b1.release)
	close(c1.release)
	for appName, done := range bcDone {
		if err := waitRegressionErr(t, done); err != nil {
			t.Errorf("%s reuse: %v", appName, err)
		}
	}

	if got := h.creations; got != 3 {
		t.Errorf("final creates = %d, want 3", got)
	}
	if got := warmCount(m.containers); got != 3 {
		t.Errorf("final warmCount = %d, want 3", got)
	}
	if got := h.blockingA.calls(); got != 2 {
		t.Errorf("A1 container calls = %d, want 2", got)
	}
	for name, container := range map[string]*fakeContainer{"A1": h.blockingA, "B1": b1, "C1": c1} {
		if got := container.calls(); got != 2 {
			t.Errorf("%s calls after reuse = %d, want 2", name, got)
		}
		if got := container.reasons(); len(got) != 0 {
			t.Errorf("%s confirmed evictions = %v, want none", name, got)
		}
		if container.removalConfirmed() {
			t.Errorf("%s had a confirmed removal, want none", name)
		}
	}
}

func TestWarmConcurrentProtectedDonorAdmissionsStayWithinActiveBudget(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 5)
	for _, appName := range []string{"fn-a", "fn-b", "fn-c"} {
		if err := runInvoke(t, cc, ff, appName, "img-1", 1, "h"); err != nil {
			t.Fatalf("seed %s: %v", appName, err)
		}
	}
	donorDemands := []WarmDemandRegistration{
		beginTestDemand(cc, "fn-a"),
		beginTestDemand(cc, "fn-b"),
		beginTestDemand(cc, "fn-c"),
	}
	defer func() {
		for _, demand := range donorDemands {
			demand.Release()
		}
	}()

	leases := make([]*containerLease, 0, 2)
	for _, appName := range []string{"fn-x", "fn-y"} {
		lease, err := cc.acquire(context.Background(), appName, "img-1", 1, ff.start())
		if err != nil {
			t.Fatalf("hold %s busy: %v", appName, err)
		}
		leases = append(leases, lease)
	}
	defer func() {
		for _, lease := range leases {
			lease.release()
		}
	}()

	type result struct {
		permit *WarmPermit
		notify <-chan struct{}
		err    error
	}
	requests := []WarmRequest{
		{App: "fn-x", Image: "img-1"},
		{App: "fn-y", Image: "img-1"},
	}
	start := make(chan struct{})
	results := make(chan result, len(requests))
	for _, req := range requests {
		go func(req WarmRequest) {
			<-start
			permit, notify, err := cc.tryReserveWarmFor(context.Background(), req)
			results <- result{permit: permit, notify: notify, err: err}
		}(req)
	}
	close(start)

	for range requests {
		admission := <-results
		if admission.err != nil || admission.permit != nil || admission.notify == nil {
			if admission.permit != nil {
				admission.permit.Release()
			}
			t.Fatalf("concurrent protected admission = (%v, %v, %v), want unavailable with notification",
				admission.permit, admission.notify, admission.err)
		}
	}
	if got := warmCount(cc); got != 5 {
		t.Fatalf("warmCount after concurrent admissions = %d, want hard bound 5", got)
	}
	for _, appName := range []string{"fn-a", "fn-b", "fn-c"} {
		pool := cc.poolFor(appName, 1)
		pool.mu.Lock()
		reserved := 0
		for _, pc := range pool.active.idle {
			if pc.reservedBy != nil {
				reserved++
			}
		}
		pool.mu.Unlock()
		if reserved != 0 {
			t.Errorf("%s protected idle reservations = %d, want 0", appName, reserved)
		}
	}
}

func TestImplProtectedDonorReleaseBeforeReuseControl(t *testing.T) {
	cc, ff := newTestCache()
	setWarm(cc, 3)
	for _, appName := range []string{"fn-a", "fn-b", "fn-c"} {
		if err := runInvoke(t, cc, ff, appName, "img-1", 1, "h"); err != nil {
			t.Fatalf("seed %s: %v", appName, err)
		}
	}
	a1 := ff.allContainers()[0]
	lease, err := cc.acquire(context.Background(), "fn-a", "img-1", 1, ff.start())
	if err != nil {
		t.Fatalf("hold A1 busy: %v", err)
	}
	demandB := beginTestDemand(cc, "fn-b")
	demandC := beginTestDemand(cc, "fn-c")
	demandA2 := beginTestDemand(cc, "fn-a")
	defer demandB.Release()
	defer demandC.Release()
	defer demandA2.Release()

	req := WarmRequest{App: "fn-a", Image: "img-1", Concurrency: 1}
	permit, notify, err := cc.tryReserveWarmFor(context.Background(), req)
	if err != nil || permit != nil || notify == nil {
		if permit != nil {
			permit.Release()
		}
		lease.release()
		t.Fatalf("A2 before A1 release = (%v, %v, %v), want unavailable with notification",
			permit, notify, err)
	}

	lease.release()
	waitRegressionSignal(t, notify, "A1 release in release-first control")
	permit, nextNotify, err := cc.tryReserveWarmFor(context.Background(), req)
	if err != nil || permit == nil || nextNotify != nil {
		t.Fatalf("A2 after A1 release = (%v, %v, %v), want A1 reuse permit",
			permit, nextNotify, err)
	}
	if got := permitCandidate(t, permit); got.c != a1 {
		permit.Release()
		t.Fatalf("A2 release-first candidate = %p, want A1 %p", got.c, a1)
	}
	demandA2.Admit()
	if err := cc.execute(WithWarmPermit(context.Background(), permit),
		"fn-a", "img-1", 1, ff.start(), "h", []byte(`{}`), nil); err != nil {
		t.Fatalf("A2 release-first reuse: %v", err)
	}
	for _, appName := range []string{"fn-b", "fn-c"} {
		demand := demandB
		if appName == "fn-c" {
			demand = demandC
		}
		demand.Admit()
		if err := runInvoke(t, cc, ff, appName, "img-1", 1, "h"); err != nil {
			t.Fatalf("%s reuse after A2: %v", appName, err)
		}
	}
	if got := ff.count(); got != 3 {
		t.Errorf("release-first creates = %d, want 3", got)
	}
	if got := warmCount(cc); got != 3 {
		t.Errorf("release-first warmCount = %d, want 3", got)
	}
	for i, container := range ff.allContainers() {
		if got := container.calls(); got != 2 {
			t.Errorf("release-first container %d calls = %d, want 2", i, got)
		}
		if got := container.reasons(); len(got) != 0 {
			t.Errorf("release-first container %d evictions = %v, want none", i, got)
		}
		if container.removalConfirmed() {
			t.Errorf("release-first container %d had a confirmed removal, want none", i)
		}
	}
}
