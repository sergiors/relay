package runtime

import (
	"container/list"
	"sync"
)

// The layer scan cache is bounded in both the number of retained layers and the
// number of retained relevant-path records. Real images have a few dozen layers
// and only a handful of relevant paths per layer, so these bounds leave ample
// headroom while keeping an untrusted archive from growing process memory
// without limit.
const (
	imageLayerScanCacheEntries = 256
	imageLayerScanCacheRecords = 1 << 16
)

// processImageLayerScanCache is process-wide on purpose: a content-addressed
// layer is identical for every image that shares it, so a worker that prepares
// many apps built on the same base image scans that base's layers once instead
// of once per app image. Entries describe immutable bytes, so reuse across
// Managers (or reloads) cannot confuse one image's content with another's.
var processImageLayerScanCache = newImageLayerScanCache(
	imageLayerScanCacheEntries, imageLayerScanCacheRecords)

// imageLayerScanKey identifies a reusable layer scan. digest is the layer
// archive blob's content digest and relevant is the exact set of container
// paths the scan retained. A scan for one relevant set says nothing about
// another, so both fields participate in the key.
type imageLayerScanKey struct {
	digest   string
	relevant string
}

// imageLayerScanRecord is one completed, reusable scan. scan is immutable once
// stored: replay only reads its slices.
type imageLayerScanRecord struct {
	scan    *imageLayerScan
	records int
	elem    *list.Element
}

// imageLayerScanPending is one in-flight scan. Waiters observe scan or err after
// done is closed; a failed scan is never inserted into the cache, and a waiter
// retries as a leader so its own context and archive bounds stay authoritative.
type imageLayerScanPending struct {
	done chan struct{}
	scan *imageLayerScan
	err  error
}

// imageLayerScanCache is an LRU cache of completed layer scans plus a
// coalescing map for concurrent identical scans. It is safe for concurrent use.
type imageLayerScanCache struct {
	mu         sync.Mutex
	maxEntries int
	maxRecords int
	entries    map[imageLayerScanKey]*imageLayerScanRecord
	pending    map[imageLayerScanKey]*imageLayerScanPending
	lru        *list.List
	records    int
}

func newImageLayerScanCache(maxEntries, maxRecords int) *imageLayerScanCache {
	if maxEntries < 1 {
		maxEntries = 1
	}
	if maxRecords < 1 {
		maxRecords = 1
	}
	return &imageLayerScanCache{
		maxEntries: maxEntries,
		maxRecords: maxRecords,
		entries:    make(map[imageLayerScanKey]*imageLayerScanRecord),
		pending:    make(map[imageLayerScanKey]*imageLayerScanPending),
		lru:        list.New(),
	}
}

// acquire atomically resolves key to a completed scan, an in-flight scan to
// wait for, or new leadership. Exactly one caller can be the leader for a key
// at a time; the leader must call complete or fail.
func (c *imageLayerScanCache) acquire(key imageLayerScanKey) (
	scan *imageLayerScan,
	records int,
	hit bool,
	pending *imageLayerScanPending,
	leader bool,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, ok := c.entries[key]; ok {
		c.lru.MoveToFront(entry.elem)
		return entry.scan, entry.records, true, nil, false
	}
	if inFlight, ok := c.pending[key]; ok {
		return nil, 0, false, inFlight, false
	}
	inFlight := &imageLayerScanPending{done: make(chan struct{})}
	c.pending[key] = inFlight
	return nil, 0, false, inFlight, true
}

// complete publishes a successful scan to the cache and wakes waiters.
func (c *imageLayerScanCache) complete(
	key imageLayerScanKey,
	pending *imageLayerScanPending,
	scan *imageLayerScan,
	records int,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.pending, key)
	c.storeLocked(key, scan, records)
	pending.scan = scan
	close(pending.done)
}

// fail wakes waiters without retaining the failed scan.
func (c *imageLayerScanCache) fail(
	key imageLayerScanKey,
	pending *imageLayerScanPending,
	err error,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.pending, key)
	pending.err = err
	close(pending.done)
}

// store retains a scan whose digest was only learned after scanning. A scan
// that exceeds the cache's record budget is not retained.
func (c *imageLayerScanCache) store(
	key imageLayerScanKey,
	scan *imageLayerScan,
	records int,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.storeLocked(key, scan, records)
}

func (c *imageLayerScanCache) storeLocked(
	key imageLayerScanKey,
	scan *imageLayerScan,
	records int,
) {
	if records > c.maxRecords {
		return
	}
	if entry, ok := c.entries[key]; ok {
		c.lru.MoveToFront(entry.elem)
		return
	}
	for len(c.entries) > 0 &&
		(len(c.entries) >= c.maxEntries ||
			c.records+records > c.maxRecords) {
		c.evictLocked()
	}
	elem := c.lru.PushFront(key)
	c.entries[key] = &imageLayerScanRecord{
		scan:    scan,
		records: records,
		elem:    elem,
	}
	c.records += records
}

func (c *imageLayerScanCache) evictLocked() {
	back := c.lru.Back()
	if back == nil {
		return
	}
	key := back.Value.(imageLayerScanKey)
	if entry, ok := c.entries[key]; ok {
		c.records -= entry.records
		delete(c.entries, key)
	}
	c.lru.Remove(back)
}
