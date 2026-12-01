package groupferry

import (
	"net/netip"
	"testing"
	"time"

	"groupferry/control"
	"groupferry/forward"
	"groupferry/monitor"
	"groupferry/queries"
)

// TestServiceRetentionArchiveEndToEnd drives the real control -> plan ->
// forward -> reconcile -> archive path and verifies the retention contract at
// the Service boundary: read-back of plan/receipts/gaps while retained, and
// an explicit beyond-retention answer (never a clean empty report) after the
// ended scope is purged.
func TestServiceRetentionArchiveEndToEnd(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	clock := queries.NewManualClock(now)
	sink := forward.NewMemorySink()
	archive, err := monitor.NewArchive(t.TempDir(),
		monitor.WithClock(clock.Now),
		monitor.WithRetention(monitor.RetentionPolicy{MaxAge: time.Hour}))
	if err != nil {
		t.Fatal(err)
	}
	service, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink, Archive: archive})
	if err != nil {
		t.Fatal(err)
	}

	group := netip.MustParseAddr("239.35.0.1")
	source := netip.MustParseAddr("192.0.2.1")
	_, err = service.ApplyControl(control.Message{
		Header:  control.Header{Version: control.Version2, Interface: "lab0", Receiver: "alpha", Sequence: 1, Generation: 1, SentAt: now},
		Records: []control.Record{{Type: control.RecordInclude, Group: group, Sources: []netip.Addr{source}, Lease: time.Minute}},
	})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := service.PublishPlan("lab0", group, source)
	if err != nil {
		t.Fatal(err)
	}
	_, report, err := service.Send(forward.Datagram{ID: "d1", Interface: "lab0", Group: group, Source: source, Payload: []byte("hello")})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Gaps) != 0 {
		t.Fatalf("unexpected gaps: %#v", report.Gaps)
	}

	result := service.InvestigateDatagram("d1")
	if result.Status != monitor.LookupRetained || result.Evidence == nil {
		t.Fatalf("service lookup after send: %+v", result)
	}
	if result.Evidence.PlanGeneration != plan.Generation || len(result.Evidence.Plan.Recipients) != 1 {
		t.Fatalf("plan read-back mismatch: %#v", result.Evidence.Plan)
	}
	if len(result.Evidence.Receipts) != 1 || result.Evidence.Receipts[0].Receiver != "alpha" {
		t.Fatalf("receipts read-back mismatch: %#v", result.Evidence.Receipts)
	}
	if len(result.Evidence.Report.Gaps) != 0 {
		t.Fatalf("gaps read-back mismatch: %#v", result.Evidence.Report.Gaps)
	}

	// Start an investigation on a second datagram and confirm the hold works
	// through the Service facade.
	_, _, err = service.Send(forward.Datagram{ID: "d2", Interface: "lab0", Group: group, Source: source, Payload: []byte("world")})
	if err != nil {
		t.Fatal(err)
	}
	held, err := service.StartInvestigation("d2")
	if err != nil {
		t.Fatal(err)
	}
	if held.Status != monitor.LookupRetained {
		t.Fatalf("start investigation result=%+v", held)
	}

	if err := service.EndReconcileScope(plan.Key, "e2e test scope ended"); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Hour)

	purged, err := service.ApplyRetention(clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	// d1 is unheld and purged; d2 is pinned by the open investigation.
	if purged.ConclusionsPurged != 1 || purged.TombstonesWritten != 1 || purged.HeldSkipped != 1 {
		t.Fatalf("purge report=%+v", purged)
	}
	if got := service.InvestigateDatagram("d1"); got.Status != monitor.LookupBeyondRetention || got.Evidence != nil {
		t.Fatalf("d1 after purge=%+v", got)
	}
	if got := service.InvestigateDatagram("d2"); got.Status != monitor.LookupRetained || got.Evidence == nil {
		t.Fatalf("d2 should be protected by hold: %+v", got)
	}

	// Closing the investigation lets the second record be cleaned too.
	if err := service.FinishInvestigation("d2"); err != nil {
		t.Fatal(err)
	}
	purged2, err := service.ApplyRetention(clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	if purged2.ConclusionsPurged != 1 {
		t.Fatalf("post-release purge=%+v", purged2)
	}
	if got := service.InvestigateDatagram("d2"); got.Status != monitor.LookupBeyondRetention {
		t.Fatalf("d2 after release purge=%+v", got)
	}
}

func TestServiceInvestigateWithoutArchiveExplicit(t *testing.T) {
	service, err := New(ServiceConfig{})
	if err != nil {
		t.Fatal(err)
	}
	result := service.InvestigateDatagram("d-x")
	if result.Status != monitor.LookupNotFound {
		t.Fatalf("expected explicit not-found without archive, got %+v", result)
	}
	if _, err := service.StartInvestigation("d-x"); err == nil {
		t.Fatal("start investigation without archive should fail")
	}
	if _, err := service.ApplyRetention(time.Now()); err == nil {
		t.Fatal("purge without archive should fail")
	}
}
