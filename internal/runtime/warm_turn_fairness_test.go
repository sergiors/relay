//go:build !integration && !e2e

package runtime

import "testing"

// TestWarmTurnAdmissionWithoutOwnershipKeepsQueueHead pins the bounded
// grant-opportunity fairness rule: only the registration that owns the
// protected turn may rotate the app queue when it is admitted. A registration
// that released the turn and is then admitted through the ordinary counted
// path consumes no grant opportunity, so the pool must stay queue head and
// the next waiter on that pool must still receive the turn.
func TestWarmTurnAdmissionWithoutOwnershipKeepsQueueHead(t *testing.T) {
	// Given: pool P queued as head with waiters d1 and d2, pool Q queued
	// behind it, and d1 owning the protected turn.
	cc, _ := newTestCache()
	setWarm(cc, 2)
	d1 := cc.beginAppDemand("app-p", 1).(*appWarmDemandRegistration)
	d2 := cc.beginAppDemand("app-p", 1).(*appWarmDemandRegistration)
	q1 := cc.beginAppDemand("app-q", 1).(*appWarmDemandRegistration)
	defer d1.Release()
	defer d2.Release()
	defer q1.Release()
	poolP := cc.poolFor("app-p", 1)
	poolQ := cc.poolFor("app-q", 1)

	if !d1.tryWarmTurn() {
		t.Fatal("d1 did not take the initial protected turn for pool P")
	}
	if d2.tryWarmTurn() {
		t.Fatal("d2 received the turn while d1 still owned it")
	}
	if q1.tryWarmTurn() {
		t.Fatal("pool Q received the turn while pool P was queue head")
	}

	queueSnapshot := func() []*appPool {
		cc.warmTurnMu.Lock()
		defer cc.warmTurnMu.Unlock()
		return append([]*appPool(nil), cc.warmTurnQueue...)
	}
	if got := queueSnapshot(); len(got) != 2 || got[0] != poolP || got[1] != poolQ {
		t.Fatalf("turn queue = %v, want [P Q]", got)
	}

	// When: d1 releases the turn without consuming it, then is admitted via
	// the non-turn counted path.
	d1.releaseWarmTurnAttempt()
	d1.AdmitWarmPermit()

	// Then: P must remain queue head — an admission without turn ownership is
	// not a grant opportunity and must not rotate the queue.
	if got := queueSnapshot(); len(got) != 2 || got[0] != poolP || got[1] != poolQ {
		t.Fatalf("turn queue after non-owner admission = %v, want [P Q] "+
			"(only the turn owner may rotate)", got)
	}
	if d1.turnQueued {
		t.Fatal("admitted d1 stayed queued for protected turns")
	}
	if poolP.turnWaiters != 1 {
		t.Fatalf("pool P turn waiters after d1 admission = %d, want 1 (d2)",
			poolP.turnWaiters)
	}

	// And: the next waiter on P still receives the turn.
	if !d2.tryWarmTurn() {
		t.Fatal("d2 was not granted the turn after a non-owner admission " +
			"(the queue head must stay with pool P)")
	}
	d2.releaseWarmTurnAttempt()

	// Cleanup drains both pools from the queue.
	d1.Release()
	d2.Release()
	q1.Release()
	if got := queueSnapshot(); len(got) != 0 {
		t.Fatalf("turn queue after every release = %v, want empty", got)
	}
}
