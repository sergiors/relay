//go:build benchmark

package benchmarks

import (
	"math"
	"sort"
)

// runtimeOverlapStats observes execution overlap from handler-reported
// invocation intervals without assuming any scheduling model.
type runtimeOverlapStats struct {
	timingIntervals        int
	maxConcurrent          int
	overlappingInvocations int
	overlapPairs           int64
}

func computeRuntimeOverlapStats(intervals []runtimeInvocationInterval) runtimeOverlapStats {
	valid := make([]runtimeInvocationInterval, 0, len(intervals))
	for _, iv := range intervals {
		if math.IsNaN(iv.startMs) || math.IsNaN(iv.endMs) ||
			math.IsInf(iv.startMs, 0) || math.IsInf(iv.endMs, 0) {
			continue
		}
		if iv.endMs > iv.startMs {
			valid = append(valid, iv)
		}
	}
	stats := runtimeOverlapStats{timingIntervals: len(valid)}
	if len(valid) == 0 {
		return stats
	}
	sort.Slice(valid, func(i, j int) bool {
		if valid[i].startMs != valid[j].startMs {
			return valid[i].startMs < valid[j].startMs
		}
		return valid[i].endMs < valid[j].endMs
	})
	starts := make([]float64, len(valid))
	ends := make([]float64, len(valid))
	for i, iv := range valid {
		starts[i] = iv.startMs
		ends[i] = iv.endMs
	}
	sortedEnds := append([]float64(nil), ends...)
	sort.Float64s(sortedEnds)

	// Touching endpoints do not overlap: process an end before a start at the
	// same timestamp.
	startIdx, endIdx, current := 0, 0, 0
	for startIdx < len(starts) {
		if endIdx < len(sortedEnds) && sortedEnds[endIdx] <= starts[startIdx] {
			current--
			endIdx++
			continue
		}
		current++
		if current > stats.maxConcurrent {
			stats.maxConcurrent = current
		}
		startIdx++
	}

	maxEndBefore := math.Inf(-1)
	for i, iv := range valid {
		overlapsEarlier := maxEndBefore > iv.startMs
		if iv.endMs > maxEndBefore {
			maxEndBefore = iv.endMs
		}
		laterEnd := sort.Search(len(starts), func(k int) bool {
			return starts[k] >= iv.endMs
		})
		if laterEnd > i+1 {
			stats.overlapPairs += int64(laterEnd - i - 1)
		}
		if overlapsEarlier || laterEnd > i+1 {
			stats.overlappingInvocations++
		}
	}
	return stats
}
