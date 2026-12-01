package monitor

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"groupferry/filters"
	"groupferry/forward"
	"groupferry/listeners"
)

type archiveTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *archiveTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *archiveTestClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func archiveKey() filters.PlanKey {
	return filters.PlanKey{Interface: "lab0", Group: netip.MustParseAddr("239.10.0.1"), Source: netip.MustParseAddr("192.0.2.10")}
}

func archiveMember(receiver string, gen uint64) listeners.Member {
	key := archiveKey()
	return listeners.Member{Key: listeners.Key{Interface: key.Interface, Group: key.Group, Receiver: receiver}, Generation: gen}
}

// reconcileFixture runs the real Reconciler over a two-recipient plan and
// returns the report plus the receipts that fed it. delivered lists receivers
// with successful receipts; failed maps receiver -> error text.
func reconcileFixture(t *testing.T, clk *archiveTestClock, key filters.PlanKey, generation uint64, id string, delivered []string, failed map[string]string) (Report, []forward.Receipt) {
	t.Helper()
	plan := filters.Plan{
		Generation: generation, BuiltAt: clk.Now(), Key: key,
		Recipients: []filters.Recipient{
			{Key: listeners.Key{Interface: key.Interface, Group: key.Group, Receiver: "alpha"}, Verdict: filters.Verdict{Eligible: true, Reason: "included-source"}},
			{Key: listeners.Key{Interface: key.Interface, Group: key.Group, Receiver: "beta"}, Verdict: filters.Verdict{Eligible: true, Reason: "any-source-member"}},
		},
	}
	members := []listeners.Member{
		{Key: listeners.Key{Interface: key.Interface, Group: key.Group, Receiver: "alpha"}, Generation: 1},
		{Key: listeners.Key{Interface: key.Interface, Group: key.Group, Receiver: "beta"}, Generation: 1},
	}
	receipts := make([]forward.Receipt, 0, len(delivered)+len(failed))
	for _, receiver := range delivered {
		receipts = append(receipts, forward.Receipt{
			DatagramID: id, PlanGeneration: generation, Interface: key.Interface,
			Group: key.Group, Source: key.Source, Receiver: receiver,
			Status: forward.ReceiptDelivered, Bytes: 7, At: clk.Now(), RuleReason: "included-source",
		})
	}
	for receiver, message := range failed {
		receipts = append(receipts, forward.Receipt{
			DatagramID: id, PlanGeneration: generation, Interface: key.Interface,
			Group: key.Group, Source: key.Source, Receiver: receiver,
			Status: forward.ReceiptFailed, Error: message, At: clk.Now(),
		})
	}
	report := New(clk.Now).Reconcile(plan, id, receipts, members)
	return report, receipts
}

func newTestArchive(t *testing.T, clk *archiveTestClock, opts ...ArchiveOption) *Archive {
	t.Helper()
	options := append([]ArchiveOption{WithClock(clk.Now)}, opts...)
	arch, err := NewArchive(t.TempDir(), options...)
	if err != nil {
		t.Fatalf("NewArchive: %v", err)
	}
	t.Cleanup(func() { _ = arch.Close() })
	return arch
}

func TestArchiveRecordAndInvestigateReadsBackPlanReceiptsAndGaps(t *testing.T) {
	clk := &archiveTestClock{now: time.Unix(1_700_000_000, 0).UTC()}
	arch := newTestArchive(t, clk)
	key := archiveKey()

	// alpha received; beta has no receipt -> one missing-delivery gap.
	report, receipts := reconcileFixture(t, clk, key, 1, "d1", []string{"alpha"}, nil)
	if len(report.Gaps) != 1 || report.Gaps[0].Kind != GapMissingDelivery || report.Gaps[0].Receiver != "beta" {
		t.Fatalf("unexpected report gaps: %#v", report.Gaps)
	}
	if _, err := arch.Record("d1", report, receipts); err != nil {
		t.Fatal(err)
	}

	result := arch.Lookup("d1")
	if result.Status != LookupRetained || result.Evidence == nil {
		t.Fatalf("lookup=%+v", result)
	}
	ev, err := arch.Investigate("d1")
	if err != nil {
		t.Fatal(err)
	}
	if ev.DatagramID != "d1" || ev.PlanGeneration != 1 || ev.Sequence == 0 {
		t.Fatalf("evidence identity wrong: %#v", ev)
	}
	// The plan as it was at reconciliation time is fully preserved.
	if ev.Plan.Generation != 1 || ev.Plan.Key != key || len(ev.Plan.Recipients) != 2 {
		t.Fatalf("plan-at-time not preserved: %#v", ev.Plan)
	}
	// Per-endpoint receipts are read back.
	if len(ev.Receipts) != 1 || ev.Receipts[0].Receiver != "alpha" || ev.Receipts[0].Status != forward.ReceiptDelivered {
		t.Fatalf("receipts not preserved: %#v", ev.Receipts)
	}
	// The classified gaps and counts are read back.
	if ev.Report.Expected != 2 || ev.Report.Delivered != 1 || len(ev.Report.Gaps) != 1 {
		t.Fatalf("report not preserved: %#v", ev.Report)
	}
	if ev.Report.Gaps[0].Kind != GapMissingDelivery || ev.Report.Gaps[0].Receiver != "beta" {
		t.Fatalf("gap not preserved: %#v", ev.Report.Gaps)
	}

	// The bundle survives a JSON encode/decode cycle (netip addresses included).
	encoded, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	var back Evidence
	if err := json.Unmarshal(encoded, &back); err != nil {
		t.Fatal(err)
	}
	if back.Plan.Key.Group.String() != key.Group.String() || back.Plan.Key.Source.String() != key.Source.String() {
		t.Fatalf("addresses lost in JSON round trip: %+v", back.Plan.Key)
	}
	if len(back.Receipts) != 1 || len(back.Report.Gaps) != 1 {
		t.Fatalf("JSON round trip dropped evidence: %+v", back)
	}

	// Unknown datagram is a distinct answer, not an empty clean report.
	if res := arch.Lookup("never-recorded"); res.Status != LookupNotFound || res.Evidence != nil {
		t.Fatalf("unknown lookup=%+v", res)
	}
	if _, err := arch.Investigate("never-recorded"); !errors.Is(err, ErrEvidenceNotFound) {
		t.Fatalf("expected ErrEvidenceNotFound, got %v", err)
	}
}

func TestArchivePurgeEndedScopeReturnsBeyondRetention(t *testing.T) {
	clk := &archiveTestClock{now: time.Unix(1_700_000_000, 0).UTC()}
	arch := newTestArchive(t, clk, WithRetention(RetentionPolicy{MaxAge: time.Hour}))
	key := archiveKey()
	otherKey := filters.PlanKey{Interface: "lab0", Group: netip.MustParseAddr("239.10.0.2"), Source: netip.MustParseAddr("192.0.2.20")}

	clean, cleanReceipts := reconcileFixture(t, clk, key, 1, "d1", []string{"alpha", "beta"}, nil)
	gapped, gappedReceipts := reconcileFixture(t, clk, key, 1, "d2", []string{"alpha"}, nil)
	other, otherReceipts := reconcileFixture(t, clk, otherKey, 1, "d3", []string{"alpha", "beta"}, nil)
	if _, err := arch.Record("d1", clean, cleanReceipts); err != nil {
		t.Fatal(err)
	}
	if _, err := arch.Record("d2", gapped, gappedReceipts); err != nil {
		t.Fatal(err)
	}
	if _, err := arch.Record("d3", other, otherReceipts); err != nil {
		t.Fatal(err)
	}
	if err := arch.EndScope(key, "members left the range"); err != nil {
		t.Fatal(err)
	}

	// Within the retention grace nothing is removed.
	early, err := arch.Purge(clk.Now().Add(30 * time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if early.ConclusionsPurged != 0 || early.TombstonesWritten != 0 || early.ScopesPurged != 0 {
		t.Fatalf("early purge should be a no-op: %+v", early)
	}
	if res := arch.Lookup("d2"); res.Status != LookupRetained {
		t.Fatalf("d2 should still be retained: %+v", res)
	}

	// Past the grace the ended range is cleaned.
	purgeAt := clk.Now().Add(2 * time.Hour)
	report, err := arch.Purge(purgeAt)
	if err != nil {
		t.Fatal(err)
	}
	if report.ConclusionsPurged != 2 || report.TombstonesWritten != 2 || report.ScopesPurged != 1 {
		t.Fatalf("purge report=%+v", report)
	}
	if report.HeldSkipped != 0 || report.BytesReclaimed <= 0 {
		t.Fatalf("unexpected purge accounting: %+v", report)
	}
	if len(report.PurgedDatagrams) != 2 {
		t.Fatalf("purged list=%v", report.PurgedDatagrams)
	}

	// Purged records answer "beyond retention" explicitly and never as an
	// empty (zero-gap) conclusion.
	for _, id := range []string{"d1", "d2"} {
		res := arch.Lookup(id)
		if res.Status != LookupBeyondRetention || res.Evidence != nil || res.Tombstone == nil {
			t.Fatalf("%s lookup after purge=%+v", id, res)
		}
		if res.Tombstone.Reason != "ended-scope-retention" || !res.Tombstone.PurgedAt.Equal(purgeAt) {
			t.Fatalf("%s tombstone=%+v", id, res.Tombstone)
		}
		_, err := arch.Investigate(id)
		if !errors.Is(err, ErrBeyondRetention) {
			t.Fatalf("%s: expected ErrBeyondRetention, got %v", id, err)
		}
		var beyond *BeyondRetentionError
		if !errors.As(err, &beyond) || beyond.Tombstone.DatagramID != id {
			t.Fatalf("%s: expected structured BeyondRetentionError, got %T %v", id, err, err)
		}
	}

	// The gapped datagram was purged too: the archive must not resurface it as
	// a clean "no missing delivery" report.
	if res := arch.Lookup("d2"); res.Evidence != nil {
		t.Fatalf("purged gapped record synthesized evidence: %+v", res.Evidence)
	}

	// An unrelated, still-active scope is untouched.
	res3 := arch.Lookup("d3")
	if res3.Status != LookupRetained || res3.Evidence == nil || len(res3.Evidence.Report.Gaps) != 0 {
		t.Fatalf("active scope d3 damaged by purge: %+v", res3)
	}

	// Sweep is idempotent.
	again, err := arch.Purge(purgeAt)
	if err != nil {
		t.Fatal(err)
	}
	if again.ConclusionsPurged != 0 || again.TombstonesWritten != 0 {
		t.Fatalf("second purge should be no-op: %+v", again)
	}

	// Tombstones and the retained scope survive reopening (recovery rebuilds
	// from frames; no corrupt tail here).
	arch2, err := NewArchive(arch.Dir(), WithClock(clk.Now), WithRetention(RetentionPolicy{MaxAge: time.Hour}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = arch2.Close() })
	recovery := arch2.Recovery()
	if recovery.Repaired || len(recovery.Truncations) != 0 {
		t.Fatalf("clean reopen reported truncation: %+v", recovery)
	}
	if recovery.Conclusions != 1 {
		t.Fatalf("expected only d3 conclusion after reopen, got %d (%+v)", recovery.Conclusions, recovery)
	}
	if arch2.Lookup("d1").Status != LookupBeyondRetention || arch2.Lookup("d2").Status != LookupBeyondRetention {
		t.Fatal("tombstones did not survive restart")
	}
	if arch2.Lookup("d3").Status != LookupRetained {
		t.Fatal("d3 did not survive restart")
	}
}

func TestArchiveInvestigationHoldBlocksPurge(t *testing.T) {
	clk := &archiveTestClock{now: time.Unix(1_700_000_000, 0).UTC()}
	arch := newTestArchive(t, clk, WithRetention(RetentionPolicy{MaxAge: time.Hour}))
	key := archiveKey()

	// d1 is the gapped datagram under investigation; d2 is clean.
	gapped, gappedReceipts := reconcileFixture(t, clk, key, 1, "d1", []string{"alpha"}, nil)
	clean, cleanReceipts := reconcileFixture(t, clk, key, 1, "d2", []string{"alpha", "beta"}, nil)
	if _, err := arch.Record("d1", gapped, gappedReceipts); err != nil {
		t.Fatal(err)
	}
	if _, err := arch.Record("d2", clean, cleanReceipts); err != nil {
		t.Fatal(err)
	}
	if err := arch.OpenInvestigation("d1"); err != nil {
		t.Fatal(err)
	}
	if err := arch.EndScope(key, "range ended while d1 investigated"); err != nil {
		t.Fatal(err)
	}

	report, err := arch.Purge(clk.Now().Add(2 * time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if report.HeldSkipped != 1 || report.ConclusionsPurged != 1 || report.TombstonesWritten != 1 {
		t.Fatalf("hold purge report=%+v", report)
	}

	// The investigated datagram is fully readable, gaps and all.
	res := arch.Lookup("d1")
	if res.Status != LookupRetained || res.Evidence == nil {
		t.Fatalf("held d1 not retained: %+v", res)
	}
	if len(res.Evidence.Report.Gaps) != 1 || res.Evidence.Report.Gaps[0].Receiver != "beta" {
		t.Fatalf("held d1 lost its gap evidence: %#v", res.Evidence.Report.Gaps)
	}
	if len(res.Evidence.Receipts) != 1 {
		t.Fatalf("held d1 receipts lost: %#v", res.Evidence.Receipts)
	}
	if arch.Lookup("d2").Status != LookupBeyondRetention {
		t.Fatal("unheld d2 should be beyond retention")
	}

	// After the investigation closes, the held record becomes purge-eligible.
	if err := arch.CloseInvestigation("d1"); err != nil {
		t.Fatal(err)
	}
	report2, err := arch.Purge(clk.Now().Add(2 * time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if report2.ConclusionsPurged != 1 || report2.HeldSkipped != 0 {
		t.Fatalf("post-release purge=%+v", report2)
	}
	if arch.Lookup("d1").Status != LookupBeyondRetention {
		t.Fatal("released d1 should now be beyond retention")
	}
}

func TestArchiveRotationDoesNotMixGenerations(t *testing.T) {
	clk := &archiveTestClock{now: time.Unix(1_700_000_000, 0).UTC()}
	// Tiny segment threshold forces size-based rotation; an explicit Rotate
	// mid-run additionally cuts a segment.
	arch := newTestArchive(t, clk, WithSegmentMaxBytes(1200))
	key := archiveKey()
	const count = 8

	for generation := uint64(1); generation <= count; generation++ {
		id := fmt.Sprintf("dg-%d", generation)
		plan := filters.Plan{
			Generation: generation, BuiltAt: clk.Now(), Key: key,
			Recipients: []filters.Recipient{{Key: listeners.Key{Interface: key.Interface, Group: key.Group, Receiver: "alpha"}, Verdict: filters.Verdict{Eligible: true, Reason: "included-source"}}},
		}
		receipts := []forward.Receipt{{
			DatagramID: id, PlanGeneration: generation, Interface: key.Interface,
			Group: key.Group, Source: key.Source, Receiver: "alpha",
			Status: forward.ReceiptDelivered, Bytes: 3, At: clk.Now(),
		}}
		members := []listeners.Member{archiveMember("alpha", generation)}
		report := New(clk.Now).Reconcile(plan, id, receipts, members)
		if len(report.Gaps) != 0 {
			t.Fatalf("generation %d unexpectedly gapped: %#v", generation, report.Gaps)
		}
		if _, err := arch.Record(id, report, receipts); err != nil {
			t.Fatal(err)
		}
		if generation == 4 {
			if err := arch.Rotate(); err != nil {
				t.Fatal(err)
			}
		}
	}
	names, err := arch.SegmentNames()
	if err != nil {
		t.Fatal(err)
	}
	if len(names) < 2 {
		t.Fatalf("rotation did not produce segments: %v", names)
	}

	// Reopen from disk and verify every read-back is a single-generation bundle.
	arch2, err := NewArchive(arch.Dir(), WithClock(clk.Now), WithSegmentMaxBytes(1200))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = arch2.Close() })
	recovery := arch2.Recovery()
	if recovery.Conclusions != count {
		t.Fatalf("recovered %d conclusions, want %d (report=%+v)", recovery.Conclusions, count, recovery)
	}
	for generation := uint64(1); generation <= count; generation++ {
		id := fmt.Sprintf("dg-%d", generation)
		ev, err := arch2.Investigate(id)
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		if ev.PlanGeneration != generation || ev.Plan.Generation != generation {
			t.Fatalf("%s mixed generations: evidence gen=%d plan gen=%d", id, ev.PlanGeneration, ev.Plan.Generation)
		}
		if len(ev.Receipts) != 1 || ev.Receipts[0].PlanGeneration != generation || ev.Receipts[0].Receiver != "alpha" {
			t.Fatalf("%s receipts crossed generations: %#v", id, ev.Receipts)
		}
		if ev.Report.Expected != 1 || ev.Report.Delivered != 1 || len(ev.Report.Gaps) != 0 {
			t.Fatalf("%s report not coherent: %#v", id, ev.Report)
		}
		exact, err := arch2.InvestigateGeneration(id, generation)
		if err != nil || exact.PlanGeneration != generation {
			t.Fatalf("%s generation-pinned read failed: %v %#v", id, err, exact)
		}
		if _, err := arch2.InvestigateGeneration(id, generation+100); !errors.Is(err, ErrEvidenceNotFound) {
			t.Fatalf("%s wrong-generation read should be not-found, got %v", id, err)
		}
	}
}

func TestArchiveCorruptTailRetainsLastCompleteConclusion(t *testing.T) {
	t.Run("garbage suffix repaired", func(t *testing.T) {
		clk := &archiveTestClock{now: time.Unix(1_700_000_000, 0).UTC()}
		arch := newTestArchive(t, clk)
		key := archiveKey()
		for i := 1; i <= 5; i++ {
			id := fmt.Sprintf("d%d", i)
			report, receipts := reconcileFixture(t, clk, key, 1, id, []string{"alpha"}, nil)
			if _, err := arch.Record(id, report, receipts); err != nil {
				t.Fatal(err)
			}
		}
		names, err := arch.SegmentNames()
		if err != nil {
			t.Fatal(err)
		}
		activePath := filepath.Join(arch.Dir(), "segments", names[len(names)-1])
		tail, err := os.OpenFile(activePath, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tail.WriteString("THIS IS NOT A FRAME TAIL\x00\x01\x02\x03"); err != nil {
			t.Fatal(err)
		}
		if err := tail.Close(); err != nil {
			t.Fatal(err)
		}

		report, err := arch.Recover()
		if err != nil {
			t.Fatal(err)
		}
		if !report.Repaired || len(report.Truncations) != 1 {
			t.Fatalf("expected one truncation, report=%+v", report)
		}
		if report.Truncations[0].LostBytes != int64(len("THIS IS NOT A FRAME TAIL\x00\x01\x02\x03")) {
			t.Fatalf("lost bytes=%d", report.Truncations[0].LostBytes)
		}
		if report.LastDatagramID != "d5" || report.Conclusions != 5 {
			t.Fatalf("last complete conclusion not retained: %+v", report)
		}
		last, ok := arch.LastConclusion()
		if !ok || last.DatagramID != "d5" {
			t.Fatalf("LastConclusion=%+v ok=%v", last, ok)
		}
		for i := 1; i <= 5; i++ {
			if res := arch.Lookup(fmt.Sprintf("d%d", i)); res.Status != LookupRetained {
				t.Fatalf("d%d lost after tail repair: %+v", i, res)
			}
		}

		// A reopened archive sees the repaired, clean prefix.
		arch2, err := NewArchive(arch.Dir(), WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = arch2.Close() })
		if rec := arch2.Recovery(); rec.Repaired {
			t.Fatalf("repaired file should be clean on reopen: %+v", rec.Truncations)
		}
	})

	t.Run("torn final frame drops only partial record", func(t *testing.T) {
		clk := &archiveTestClock{now: time.Unix(1_700_000_000, 0).UTC()}
		dir := t.TempDir()
		arch, err := NewArchive(dir, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		key := archiveKey()
		for i := 1; i <= 4; i++ {
			id := fmt.Sprintf("d%d", i)
			report, receipts := reconcileFixture(t, clk, key, 1, id, []string{"alpha"}, nil)
			if _, err := arch.Record(id, report, receipts); err != nil {
				t.Fatal(err)
			}
		}
		if err := arch.Close(); err != nil {
			t.Fatal(err)
		}
		names, err := arch.SegmentNames()
		if err != nil {
			t.Fatal(err)
		}
		activePath := filepath.Join(dir, "segments", names[len(names)-1])
		info, err := os.Stat(activePath)
		if err != nil {
			t.Fatal(err)
		}
		// Slice the last 24 bytes off the tail: cuts into d4's frame.
		if err := os.Truncate(activePath, info.Size()-24); err != nil {
			t.Fatal(err)
		}

		recovered, err := NewArchive(dir, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = recovered.Close() })
		rep := recovered.Recovery()
		if !rep.Repaired || rep.Conclusions != 3 || rep.LastDatagramID != "d3" {
			t.Fatalf("recovery report=%+v", rep)
		}
		if last, ok := recovered.LastConclusion(); !ok || last.DatagramID != "d3" {
			t.Fatalf("last conclusion=%+v ok=%v", last, ok)
		}
		if res := recovered.Lookup("d4"); res.Status != LookupNotFound {
			t.Fatalf("torn d4 should be absent, got %+v", res)
		}
		if res := recovered.Lookup("d3"); res.Status != LookupRetained {
			t.Fatalf("d3 should survive: %+v", res)
		}
		// The repaired log accepts new conclusions and stays coherent.
		report, receipts := reconcileFixture(t, clk, key, 1, "d5", []string{"alpha", "beta"}, nil)
		if _, err := recovered.Record("d5", report, receipts); err != nil {
			t.Fatalf("append after repair failed: %v", err)
		}
		if res := recovered.Lookup("d5"); res.Status != LookupRetained {
			t.Fatalf("d5 after repair: %+v", res)
		}
		arch3, err := NewArchive(dir, WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = arch3.Close() })
		if arch3.Recovery().Conclusions != 4 {
			t.Fatalf("expected d1,d2,d3,d5 after repair+append, got %d", arch3.Recovery().Conclusions)
		}
	})
}

func TestArchiveEmptyAndStats(t *testing.T) {
	clk := &archiveTestClock{now: time.Unix(100, 0).UTC()}
	arch := newTestArchive(t, clk)
	stats := arch.Stats()
	if stats.Conclusions != 0 || stats.Tombstones != 0 || stats.Holds != 0 || stats.Segments != 0 {
		t.Fatalf("empty stats=%+v", stats)
	}
	if report, err := arch.Purge(clk.Now()); err != nil || report.ConclusionsPurged != 0 {
		t.Fatalf("purge empty: %+v err=%v", report, err)
	}
	if _, err := arch.Record("", Report{}, nil); err == nil {
		t.Fatal("empty datagram id accepted")
	}
	if err := arch.OpenInvestigation(""); err == nil {
		t.Fatal("empty hold id accepted")
	}
}

func TestArchiveConcurrentRecords(t *testing.T) {
	clk := &archiveTestClock{now: time.Unix(1_700_000_000, 0).UTC()}
	arch := newTestArchive(t, clk)
	key := archiveKey()
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("c-%02d", i)
			gen := uint64(i + 1)
			report := Report{
				GeneratedAt: time.Unix(int64(1700000000+i), 0).UTC(),
				Expected:    1, Delivered: 1,
				Plan: filters.Plan{Generation: gen, Key: key, Recipients: []filters.Recipient{
					{Key: listeners.Key{Interface: key.Interface, Group: key.Group, Receiver: "alpha"}},
				}},
			}
			receipts := []forward.Receipt{{DatagramID: id, PlanGeneration: gen, Receiver: "alpha", Status: forward.ReceiptDelivered}}
			if _, err := arch.Record(id, report, receipts); err != nil {
				t.Errorf("record %s: %v", id, err)
			}
		}(i)
	}
	wg.Wait()
	if stats := arch.Stats(); stats.Conclusions != 24 {
		t.Fatalf("conclusions=%d want 24", stats.Conclusions)
	}
	for i := 0; i < 24; i++ {
		id := fmt.Sprintf("c-%02d", i)
		ev, err := arch.Investigate(id)
		if err != nil {
			t.Fatalf("read %s: %v", id, err)
		}
		if len(ev.Receipts) != 1 || ev.Receipts[0].DatagramID != id {
			t.Fatalf("bad evidence for %s: %#v", id, ev.Receipts)
		}
	}
}
