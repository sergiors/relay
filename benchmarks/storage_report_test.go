//go:build benchmark

package benchmarks

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func renderStorageConcise(
	results []storageScenarioResult, guards []storageGuardResult,
) string {
	var b strings.Builder
	b.WriteString("# Relay invocation-state storage lifecycle benchmark\n\n")
	b.WriteString("Repeated cycles against the same test-owned Redis stream/group " +
		"and NATS stream/durable/KV bucket; production TTL expiry, ACKED trimming, " +
		"and bounded CleanupInvocationState with accelerated retention.\n\n")
	writeRedisStorageWorkload(&b, results)
	writeNATSStorageWorkload(&b, results)
	writeStorageGuards(&b, guards)
	return b.String()
}

func writeRedisStorageWorkload(
	b *strings.Builder, results []storageScenarioResult,
) {
	b.WriteString("## Redis workload (medians over cycles)\n\n")
	b.WriteString("| Events | Cycles | Settle med (msg/s) | TTL expiry med | " +
		"Trim med (ms, entries) | Keys settle→expiry | Stream len settle→trim | " +
		"Invocation-key mem settle (B) | Redis global used_memory settle (B) | " +
		"Stream mem settle→trim (B) | Correctness |\n")
	b.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, res := range results {
		if res.broker != "redis" {
			continue
		}
		settleRates := make([]float64, 0, len(res.cycles))
		expiries := make([]float64, 0, len(res.cycles))
		trimDurs := make([]float64, 0, len(res.cycles))
		trimmeds := make([]float64, 0, len(res.cycles))
		last := res.cycles[len(res.cycles)-1].redis
		for _, cycle := range res.cycles {
			settleRates = append(settleRates, cycle.settleRate)
			expiries = append(expiries, float64(cycle.redis.expiryDur))
			trimDurs = append(trimDurs, float64(cycle.redis.trimDur))
			trimmeds = append(trimmeds, float64(cycle.redis.trimmed))
		}
		fmt.Fprintf(b, "| %d | %d | %.0f | %s | %s / %.0f | %d→%d | %d→%d | %d | %d | %d→%d | %s |\n",
			res.size, len(res.cycles), median(settleRates),
			time.Duration(median(expiries)).Round(time.Millisecond),
			time.Duration(median(trimDurs)).Round(time.Millisecond),
			median(trimmeds),
			last.keysAfterSettle.Live, last.keysAfterExpiry.Live,
			last.streamAfterSettle.Length, last.streamAfterTrim.Length,
			last.keysAfterSettle.Memory, last.memAfterSettle,
			last.streamAfterSettle.Memory, last.streamAfterTrim.Memory,
			redisStorageCorrectness(res))
	}
}

func writeNATSStorageWorkload(
	b *strings.Builder, results []storageScenarioResult,
) {
	b.WriteString("\n## NATS workload (medians over cycles)\n\n")
	b.WriteString("| Events | Cycles | Settle med (msg/s) | Cleanup med (ms, passes) | " +
		"Terminal med (ms, passes) | Tombstone med (ms, passes) | " +
		"Combined med (ms, passes) | Idle med (ms, passes) | Loop overhead med (ms) | " +
		"Enumeration med (ms) | Terminal enum med (ms) | Tombstone enum med (ms) | " +
		"Combined enum med (ms) | Record read med (ms) | Record delete med (ms) | " +
		"Marker purge med (ms) | " +
		"KV live settle→cleanup | Terminal settle | Backing msgs post-cleanup | " +
		"KV bytes settle→cleanup | Deletion markers last | History | Physical disk | Correctness |\n")
	b.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, res := range results {
		if res.broker != "nats" {
			continue
		}
		settleRates := make([]float64, 0, len(res.cycles))
		cleanupDurs := make([]float64, 0, len(res.cycles))
		passes := make([]float64, 0, len(res.cycles))
		terminalDurs := make([]float64, 0, len(res.cycles))
		terminalPasses := make([]float64, 0, len(res.cycles))
		tombstoneDurs := make([]float64, 0, len(res.cycles))
		tombstonePasses := make([]float64, 0, len(res.cycles))
		combinedDurs := make([]float64, 0, len(res.cycles))
		combinedPasses := make([]float64, 0, len(res.cycles))
		idleDurs := make([]float64, 0, len(res.cycles))
		idlePasses := make([]float64, 0, len(res.cycles))
		loopOverheads := make([]float64, 0, len(res.cycles))
		enumerationDurs := make([]float64, 0, len(res.cycles))
		terminalEnumDurs := make([]float64, 0, len(res.cycles))
		tombstoneEnumDurs := make([]float64, 0, len(res.cycles))
		combinedEnumDurs := make([]float64, 0, len(res.cycles))
		recordReadDurs := make([]float64, 0, len(res.cycles))
		recordDeleteDurs := make([]float64, 0, len(res.cycles))
		markerPurgeDurs := make([]float64, 0, len(res.cycles))
		last := res.cycles[len(res.cycles)-1]
		for _, cycle := range res.cycles {
			settleRates = append(settleRates, cycle.settleRate)
			cleanupDurs = append(cleanupDurs, float64(cycle.nats.cleanupDur))
			passes = append(passes, float64(cycle.nats.cleanupPasses))
			terminalDurs = append(terminalDurs, float64(cycle.nats.cleanupTerminalDur))
			terminalPasses = append(
				terminalPasses, float64(cycle.nats.cleanupTerminalPasses))
			tombstoneDurs = append(
				tombstoneDurs, float64(cycle.nats.cleanupTombstoneDur))
			tombstonePasses = append(
				tombstonePasses, float64(cycle.nats.cleanupTombstonePasses))
			combinedDurs = append(
				combinedDurs, float64(cycle.nats.cleanupCombinedDur))
			combinedPasses = append(
				combinedPasses, float64(cycle.nats.cleanupCombinedPasses))
			idleDurs = append(idleDurs, float64(cycle.nats.cleanupIdleDur))
			idlePasses = append(
				idlePasses, float64(cycle.nats.cleanupIdlePasses))
			loopOverheads = append(
				loopOverheads, float64(cycle.nats.cleanupLoopOverhead))
			enumerationDurs = append(
				enumerationDurs, float64(cycle.nats.cleanupEnumerationDur))
			terminalEnumDurs = append(
				terminalEnumDurs,
				float64(cycle.nats.cleanupTerminalEnumerationDur))
			tombstoneEnumDurs = append(
				tombstoneEnumDurs,
				float64(cycle.nats.cleanupTombstoneEnumerationDur))
			combinedEnumDurs = append(
				combinedEnumDurs,
				float64(cycle.nats.cleanupCombinedEnumerationDur))
			recordReadDurs = append(
				recordReadDurs, float64(cycle.nats.cleanupRecordReadDur))
			recordDeleteDurs = append(
				recordDeleteDurs, float64(cycle.nats.cleanupRecordDeleteDur))
			markerPurgeDurs = append(
				markerPurgeDurs, float64(cycle.nats.cleanupMarkerPurgeDur))
		}
		n := last.nats
		fmt.Fprintf(b,
			"| %d | %d | %.0f | %s / %.0f | %s / %.0f | %s / %.0f | %s / %.0f | %s / %.0f | %.3f | %s | %s | %s | %s | %s | %s | %s | %d→%d | %d | %d | %d→%d | %d | %d | n/a | %s |\n",
			res.size, len(res.cycles), median(settleRates),
			time.Duration(median(cleanupDurs)).Round(time.Millisecond),
			median(passes),
			time.Duration(median(terminalDurs)).Round(time.Millisecond),
			median(terminalPasses),
			time.Duration(median(tombstoneDurs)).Round(time.Millisecond),
			median(tombstonePasses),
			time.Duration(median(combinedDurs)).Round(time.Millisecond),
			median(combinedPasses),
			time.Duration(median(idleDurs)).Round(time.Millisecond),
			median(idlePasses),
			median(loopOverheads)/float64(time.Millisecond),
			time.Duration(median(enumerationDurs)).Round(time.Millisecond),
			time.Duration(median(terminalEnumDurs)).Round(time.Millisecond),
			time.Duration(median(tombstoneEnumDurs)).Round(time.Millisecond),
			time.Duration(median(combinedEnumDurs)).Round(time.Millisecond),
			time.Duration(median(recordReadDurs)).Round(time.Millisecond),
			time.Duration(median(recordDeleteDurs)).Round(time.Millisecond),
			time.Duration(median(markerPurgeDurs)).Round(time.Millisecond),
			n.kvAfterSettle.Live, n.kvAfterCleanup.Live,
			n.kvAfterSettle.Terminal,
			n.kvAfterCleanup.BackingMsgs,
			n.kvAfterSettle.BackingBytes, n.kvAfterCleanup.BackingBytes,
			n.kvAfterCleanup.DerivedDeleteMarkers,
			n.kvAfterCleanup.HistoryLimit,
			natsStorageCorrectness(res))
	}
}

func writeStorageGuards(
	b *strings.Builder, guards []storageGuardResult,
) {
	b.WriteString("\n## Guard preservation (protected / unsettled / unconfirmed / not-expired)\n\n")
	b.WriteString("| Broker | Retention | Protected | Unsettled | Unconfirmed | " +
		"Not-expired | Trim protected pending | Notes |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|\n")
	for _, guard := range guards {
		fmt.Fprintf(b, "| %s | %s | %t | %t | %t | %t | %t | %s |\n",
			guard.broker, guard.retention, guard.protected, guard.unsettled,
			guard.unconfirmed, guard.notExpired, guard.trimProtected, guard.notes)
	}
}

func renderStorageSummary(
	results []storageScenarioResult, guards []storageGuardResult,
) string {
	var b strings.Builder
	b.WriteString(renderStorageConcise(results, guards))
	b.WriteString("\n## Per-cycle detail\n\n")
	writeRedisStorageCycleDetail(&b, results)
	writeNATSStorageCycleDetail(&b, results)
	writeStorageNotes(&b)
	return b.String()
}

func writeRedisStorageCycleDetail(
	b *strings.Builder, results []storageScenarioResult,
) {
	b.WriteString("### Redis\n\n")
	b.WriteString("| Events | Cycle | Publish (s) | Settle (s) | TTL min→max | " +
		"Keys settle/expiry/trim | Stream len before→after trim | Trimmed | " +
		"Invocation-key mem at settle (B) | Redis global used_memory settle→trim (B) | " +
		"Stream mem at trim (B) | XINFO entries-added |\n")
	b.WriteString("|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---|\n")
	for _, res := range results {
		if res.broker != "redis" {
			continue
		}
		for _, cycle := range res.cycles {
			rm := cycle.redis
			fmt.Fprintf(b,
				"| %d | %d | %.2f | %.2f | %s→%s | %d/%d/%d | %d→%d | %d | %d | %d→%d | %d | %s |\n",
				res.size, cycle.cycle,
				cycle.publishDur.Seconds(), cycle.settleDur.Seconds(),
				rm.keysAfterSettle.TTLMin.Round(time.Millisecond),
				rm.keysAfterSettle.TTLMax.Round(time.Millisecond),
				rm.keysAfterSettle.Live, rm.keysAfterExpiry.Live,
				rm.keysAfterTrim.Live,
				rm.streamAfterExpiry.Length, rm.streamAfterTrim.Length,
				rm.trimmed,
				rm.keysAfterSettle.Memory,
				rm.memAfterSettle, rm.memAfterTrim,
				rm.streamAfterTrim.Memory,
				rm.streamAfterTrim.Info["entries-added"])
		}
	}
}

func writeNATSStorageCycleDetail(
	b *strings.Builder, results []storageScenarioResult,
) {
	b.WriteString("\n### NATS\n\n")
	b.WriteString("| Events | Cycle | Publish (s) | Settle (s) | Retention wait | " +
		"Cleanup (s, passes) | Terminal (s, passes) | Tombstone (s, passes) | " +
		"Combined (s, passes) | Idle (s, passes) | Loop overhead | " +
		"Enumeration (s) | Terminal enum (s) | Tombstone enum (s) | " +
		"Combined enum (s) | Record read (s) | Record delete (s) | Marker purge (s) | " +
		"Deleted/Retained/Preserved/Purged | KV live settle→cleanup | " +
		"KV msgs before→after | KV bytes before→after | Source msgs after settle | " +
		"Sample history | Physical disk |\n")
	b.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---|\n")
	for _, res := range results {
		if res.broker != "nats" {
			continue
		}
		for _, cycle := range res.cycles {
			nm := cycle.nats
			disk := "n/a"
			if nm.physicalDiskBytes >= 0 {
				disk = formatBytes(nm.physicalDiskBytes)
			}
			fmt.Fprintf(b,
				"| %d | %d | %.2f | %.2f | %s | %s / %d | %s / %d | %s / %d | %s / %d | %s / %d | %s | %s | %s | %s | %s | %s | %s | %s | %d/%d/%d/%d | %d→%d | %d→%d | %d→%d | %d | %d (%s) | %s |\n",
				res.size, cycle.cycle,
				cycle.publishDur.Seconds(), cycle.settleDur.Seconds(),
				nm.retentionWait.Round(time.Millisecond),
				nm.cleanupDur.Round(time.Millisecond), nm.cleanupPasses,
				nm.cleanupTerminalDur.Round(time.Millisecond), nm.cleanupTerminalPasses,
				nm.cleanupTombstoneDur.Round(time.Millisecond), nm.cleanupTombstonePasses,
				nm.cleanupCombinedDur.Round(time.Millisecond), nm.cleanupCombinedPasses,
				nm.cleanupIdleDur.Round(time.Millisecond), nm.cleanupIdlePasses,
				nm.cleanupLoopOverhead.Round(time.Millisecond),
				nm.cleanupEnumerationDur.Round(time.Millisecond),
				nm.cleanupTerminalEnumerationDur.Round(time.Millisecond),
				nm.cleanupTombstoneEnumerationDur.Round(time.Millisecond),
				nm.cleanupCombinedEnumerationDur.Round(time.Millisecond),
				nm.cleanupRecordReadDur.Round(time.Millisecond),
				nm.cleanupRecordDeleteDur.Round(time.Millisecond),
				nm.cleanupMarkerPurgeDur.Round(time.Millisecond),
				nm.cleanup.Deleted, nm.cleanup.Retained, nm.cleanup.Preserved,
				nm.cleanup.Purged,
				nm.kvAfterSettle.Live, nm.kvAfterCleanup.Live,
				nm.kvAfterSettle.BackingMsgs, nm.kvAfterCleanup.BackingMsgs,
				nm.kvAfterSettle.BackingBytes, nm.kvAfterCleanup.BackingBytes,
				nm.sourceMsgsAfterSettle,
				nm.sampleHistory, nm.sampleHistoryLastOps, disk)
		}
	}
}

func writeStorageNotes(b *strings.Builder) {
	b.WriteString("\nNATS cleanup timing is reported as total maintenance wall time " +
		"(Cleanup) partitioned into timed per-pass calls: Terminal passes report " +
		"Deleted > 0 with Purged == 0, Tombstone passes report Purged > 0 with " +
		"Deleted == 0, Combined passes report both, and Idle passes report neither. " +
		"Loop overhead is the residual between Cleanup and the four phase durations. " +
		"The phase durations and loop overhead sum to total maintenance time. " +
		"Phase wall times include per-pass store binding/decoding, and component " +
		"timings include failed/retried attempts and may appear in passes " +
		"classified by outcome: an Idle pass reports neither Deleted nor Purged, " +
		"but its operation durations may still include enumeration or " +
		"preserved-record inspection. Enumeration is all lastRevision/nextRevision " +
		"time, Terminal/Tombstone/Combined enumeration isolate those pass classes, " +
		"and Record read/delete and Marker purge report the underlying StateCleanup " +
		"operation durations.\n")
	b.WriteString("\nNotes: NATS physical disk is reported as n/a because the " +
		"server store path is not exposed safely through TEST_NATS_URI; JetStream " +
		"logical storage is the backing-stream State.Bytes above. Production " +
		"cleanup reclaims Relay-owned deletion markers by purging each exact key " +
		"subject through the exclusive sequence after the marker, so post-cleanup " +
		"backing-stream msgs and deletion markers return to zero while newer " +
		"revisions, other keys, foreign keys, and the stream config stay " +
		"untouched. Deletion markers do not imply physical disk reclaim by " +
		"themselves. Redis stream memory comes from MEMORY USAGE " +
		"and length from XLEN/XINFO STREAM. Redis invocation-key memory is the " +
		"per-key MEMORY USAGE sum for the Relay invocation prefix; Redis global " +
		"used_memory is server-wide INFO memory, and stream memory is MEMORY USAGE " +
		"for the benchmark stream only.\n")
}

func redisStorageCorrectness(res storageScenarioResult) string {
	for _, cycle := range res.cycles {
		rm := cycle.redis
		if rm.keysAfterSettle.Live != int64(res.size) ||
			rm.keysAfterSettle.TTL != int64(res.size) ||
			rm.keysAfterExpiry.Live != 0 ||
			rm.trimmed <= 0 ||
			rm.streamAfterTrim.Length != rm.streamAfterExpiry.Length-rm.trimmed {
			return "FAILED"
		}
	}
	return "ok"
}

func natsStorageCorrectness(res storageScenarioResult) string {
	for _, cycle := range res.cycles {
		nm := cycle.nats
		if nm.cleanup.Deleted != res.size ||
			nm.cleanup.Retained != 0 || nm.cleanup.Preserved != 0 ||
			nm.cleanup.Purged != res.size ||
			nm.kvAfterCleanup.Live != 0 ||
			nm.kvAfterSettle.Terminal != res.size ||
			nm.kvAfterSettle.BackingMsgs != uint64(res.size) ||
			nm.kvAfterCleanup.BackingMsgs != 0 ||
			nm.kvAfterCleanup.DerivedDeleteMarkers != 0 ||
			nm.sourceMsgsAfterSettle != 0 {
			return "FAILED"
		}
	}
	return "ok"
}

func logStorageScenario(t *testing.T, res storageScenarioResult) {
	t.Helper()
	for _, cycle := range res.cycles {
		if cycle.redis != nil {
			rm := cycle.redis
			t.Logf("broker=redis size=%d cycle=%d publish=%.2fs settle=%.2fs "+
				"ttlExpiry=%s trim=%.1fms/%d entries keys=%d→%d→%d "+
				"streamLen=%d→%d→%d redis_stream_memory_bytes_settle_to_trim=%d→%d "+
				"redis_invocation_key_memory_bytes_at_settle=%d "+
				"redis_global_used_memory_bytes_before_to_expiry_to_trim=%d→%d→%d",
				res.size, cycle.cycle,
				cycle.publishDur.Seconds(), cycle.settleDur.Seconds(),
				rm.expiryDur.Round(time.Millisecond),
				float64(rm.trimDur)/float64(time.Millisecond), rm.trimmed,
				rm.keysAfterSettle.Live, rm.keysAfterExpiry.Live,
				rm.keysAfterTrim.Live,
				rm.streamAfterSettle.Length, rm.streamAfterExpiry.Length,
				rm.streamAfterTrim.Length,
				rm.streamAfterSettle.Memory, rm.streamAfterTrim.Memory,
				rm.keysAfterSettle.Memory,
				rm.memBefore, rm.memAfterExpiry, rm.memAfterTrim)
		}
		if cycle.nats != nil {
			nm := cycle.nats
			t.Logf("broker=nats size=%d cycle=%d publish=%.2fs settle=%.2fs "+
				"retentionWait=%s cleanup=%.2fs passes=%d "+
				"terminalCleanup=%.2fs/%d tombstoneReclaim=%.2fs/%d "+
				"combined=%.2fs/%d idle=%.2fs/%d loopOverhead=%.3fs "+
				"enumeration=%.2fs terminalEnum=%.2fs tombstoneEnum=%.2fs "+
				"combinedEnum=%.2fs recordRead=%.2fs recordDelete=%.2fs markerPurge=%.2fs "+
				"scanned=%d deleted=%d retained=%d preserved=%d purged=%d "+
				"kvLive=%d→%d terminal=%d msgs=%d→%d bytes=%d→%d "+
				"deleteMarkers=%d history=%d sampleHistory=%d(%s) sourceMsgs=%d",
				res.size, cycle.cycle,
				cycle.publishDur.Seconds(), cycle.settleDur.Seconds(),
				nm.retentionWait.Round(time.Millisecond),
				nm.cleanupDur.Seconds(), nm.cleanupPasses,
				nm.cleanupTerminalDur.Seconds(), nm.cleanupTerminalPasses,
				nm.cleanupTombstoneDur.Seconds(), nm.cleanupTombstonePasses,
				nm.cleanupCombinedDur.Seconds(), nm.cleanupCombinedPasses,
				nm.cleanupIdleDur.Seconds(), nm.cleanupIdlePasses,
				nm.cleanupLoopOverhead.Seconds(),
				nm.cleanupEnumerationDur.Seconds(),
				nm.cleanupTerminalEnumerationDur.Seconds(),
				nm.cleanupTombstoneEnumerationDur.Seconds(),
				nm.cleanupCombinedEnumerationDur.Seconds(),
				nm.cleanupRecordReadDur.Seconds(),
				nm.cleanupRecordDeleteDur.Seconds(),
				nm.cleanupMarkerPurgeDur.Seconds(),
				nm.cleanup.Scanned, nm.cleanup.Deleted,
				nm.cleanup.Retained, nm.cleanup.Preserved, nm.cleanup.Purged,
				nm.kvAfterSettle.Live, nm.kvAfterCleanup.Live,
				nm.kvAfterSettle.Terminal,
				nm.kvAfterSettle.BackingMsgs, nm.kvAfterCleanup.BackingMsgs,
				nm.kvAfterSettle.BackingBytes, nm.kvAfterCleanup.BackingBytes,
				nm.kvAfterCleanup.DerivedDeleteMarkers,
				nm.kvAfterCleanup.HistoryLimit,
				nm.sampleHistory, nm.sampleHistoryLastOps,
				nm.sourceMsgsAfterSettle)
		}
	}
}

func logStorageGuard(t *testing.T, guard storageGuardResult) {
	t.Helper()
	t.Logf("guard broker=%s retention=%s protected=%t unsettled=%t "+
		"unconfirmed=%t notExpired=%t trimProtected=%t notes=%s",
		guard.broker, guard.retention, guard.protected, guard.unsettled,
		guard.unconfirmed, guard.notExpired, guard.trimProtected, guard.notes)
}
