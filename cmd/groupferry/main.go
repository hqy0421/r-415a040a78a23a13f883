package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	groupferry "groupferry"
	"groupferry/control"
	"groupferry/filters"
	"groupferry/forward"
	"groupferry/monitor"
	"groupferry/queries"
)

func main() {
	log.SetFlags(0)
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "serve":
		if err := serve(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
	case "demo":
		if err := demo(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
	case "decode":
		if err := decode(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
	case "investigate":
		if err := investigate(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
	case "purge":
		if err := purgeArchive(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: groupferry serve [options] | groupferry demo [-json] | groupferry decode <frame.bin> | groupferry investigate -dir <archive> -datagram <id> [-json] | groupferry purge -dir <archive> [-max-age d] [-now RFC3339] [-json]")
}

func serve(args []string) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	controlAddress := flags.String("control", "127.0.0.1:7351", "loopback control UDP address")
	dataAddress := flags.String("data", "127.0.0.1:7352", "loopback data UDP address")
	receivers := flags.String("receivers", "", "comma-separated receiver=loopback-host:port mappings")
	evidenceDir := flags.String("evidence-dir", "", "directory for the retention-managed reconciliation evidence log")
	retentionMaxAge := flags.Duration("retention-max-age", 7*24*time.Hour, "grace period after a reconciliation scope ends before cleanup")
	segmentMaxBytes := flags.Int64("segment-max-bytes", 4<<20, "rotate evidence segments once they exceed this many bytes")
	sweepInterval := flags.Duration("retention-sweep-interval", 0, "if positive, run a retention purge sweep at this interval")
	if err := flags.Parse(args); err != nil {
		return err
	}
	sink := forward.NewUDPSink()
	if *receivers != "" {
		for _, mapping := range strings.Split(*receivers, ",") {
			parts := strings.SplitN(mapping, "=", 2)
			if len(parts) != 2 {
				return fmt.Errorf("invalid receiver mapping %q", mapping)
			}
			if err := sink.Register(parts[0], parts[1]); err != nil {
				return fmt.Errorf("receiver %q: %w", parts[0], err)
			}
		}
	}
	var archive *monitor.Archive
	if *evidenceDir != "" {
		var err error
		archive, err = monitor.NewArchive(*evidenceDir,
			monitor.WithRetention(monitor.RetentionPolicy{MaxAge: *retentionMaxAge}),
			monitor.WithSegmentMaxBytes(*segmentMaxBytes))
		if err != nil {
			return fmt.Errorf("open evidence archive: %w", err)
		}
	}
	service, err := groupferry.New(groupferry.ServiceConfig{Sink: sink, Query: queries.DefaultConfig(), Archive: archive})
	if err != nil {
		return err
	}
	server, err := groupferry.NewServer(service, groupferry.ServerConfig{ControlAddress: *controlAddress, DataAddress: *dataAddress, ReadBuffer: 65535})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := server.Listen(ctx); err != nil {
		return err
	}
	if archive != nil && *sweepInterval > 0 {
		go runRetentionSweep(ctx, archive, *sweepInterval)
	}
	controlBound, dataBound := server.Addresses()
	log.Printf("GroupFerry control=%s data=%s evidence=%s", controlBound, dataBound, *evidenceDir)
	<-ctx.Done()
	if archive != nil {
		_ = archive.Close()
	}
	return server.Close()
}

func runRetentionSweep(ctx context.Context, archive *monitor.Archive, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			report, err := archive.Purge(time.Now().UTC())
			if err != nil {
				log.Printf("retention sweep failed: %v", err)
				continue
			}
			if report.ConclusionsPurged > 0 || report.TombstonesWritten > 0 {
				log.Printf("retention sweep purged %d conclusions (%d datagrams) reclaimed %d bytes",
					report.ConclusionsPurged, len(report.PurgedDatagrams), report.BytesReclaimed)
			}
		}
	}
}

func investigate(args []string) error {
	flags := flag.NewFlagSet("investigate", flag.ContinueOnError)
	dir := flags.String("dir", "", "evidence archive directory")
	datagramID := flags.String("datagram", "", "datagram id to investigate")
	asJSON := flags.Bool("json", false, "emit JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *dir == "" || *datagramID == "" {
		return errors.New("investigate requires -dir and -datagram")
	}
	archive, err := monitor.NewArchive(*dir)
	if err != nil {
		return err
	}
	defer archive.Close()
	result := archive.Lookup(*datagramID)
	if *asJSON {
		encoded, _ := json.MarshalIndent(result, "", "  ")
		fmt.Println(string(encoded))
		return nil
	}
	switch result.Status {
	case monitor.LookupRetained:
		e := result.Evidence
		fmt.Printf("datagram=%s status=retained sequence=%d segment=%s plan_generation=%d expected=%d delivered=%d gaps=%d receipts=%d\n",
			e.DatagramID, e.Sequence, e.Segment, e.PlanGeneration, e.Report.Expected, e.Report.Delivered, len(e.Report.Gaps), len(e.Receipts))
		for _, gap := range e.Report.Gaps {
			fmt.Printf("  gap %s receiver=%s observed=%s\n", gap.Kind, gap.Receiver, gap.Observed)
		}
	case monitor.LookupBeyondRetention:
		tb := result.Tombstone
		fmt.Printf("datagram=%s status=beyond-retention scope=%s generation=%d purged_at=%s reason=%s\n",
			tb.DatagramID, scopeLabel(tb.Scope), tb.PlanGeneration, tb.PurgedAt.Format(time.RFC3339), tb.Reason)
		fmt.Println("  evidence was actively removed by retention; this is not a clean/no-loss reconciliation")
	default:
		fmt.Printf("datagram=%s status=not-found: %s\n", *datagramID, result.Message)
	}
	return nil
}

func purgeArchive(args []string) error {
	flags := flag.NewFlagSet("purge", flag.ContinueOnError)
	dir := flags.String("dir", "", "evidence archive directory")
	maxAge := flags.Duration("max-age", 7*24*time.Hour, "grace period after scope end before purging")
	maxRecordAge := flags.Duration("max-record-age", 0, "optional age sweep for records without explicit scope end")
	nowText := flags.String("now", "", "override evaluation time (RFC3339) for deterministic runs")
	asJSON := flags.Bool("json", false, "emit JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *dir == "" {
		return errors.New("purge requires -dir")
	}
	now := time.Now().UTC()
	if *nowText != "" {
		parsed, err := time.Parse(time.RFC3339, *nowText)
		if err != nil {
			return fmt.Errorf("invalid -now: %w", err)
		}
		now = parsed
	}
	archive, err := monitor.NewArchive(*dir, monitor.WithRetention(monitor.RetentionPolicy{MaxAge: *maxAge, MaxRecordAge: *maxRecordAge}))
	if err != nil {
		return err
	}
	defer archive.Close()
	report, err := archive.Purge(now)
	if err != nil {
		return err
	}
	if *asJSON {
		encoded, _ := json.MarshalIndent(report, "", "  ")
		fmt.Println(string(encoded))
		return nil
	}
	fmt.Printf("purge at %s: scopes=%d purged_scopes=%d conclusions=%d held_skipped=%d tombstones=%d segments_removed=%d rewritten=%d reclaimed=%d bytes\n",
		report.EvaluatedAt.Format(time.RFC3339), report.ScopesConsidered, report.ScopesPurged, report.ConclusionsPurged,
		report.HeldSkipped, report.TombstonesWritten, report.SegmentsRemoved, report.SegmentsRewritten, report.BytesReclaimed)
	for _, id := range report.PurgedDatagrams {
		fmt.Printf("  purged %s\n", id)
	}
	return nil
}

func scopeLabel(key filters.PlanKey) string {
	group, source := "", ""
	if key.Group.IsValid() {
		group = key.Group.String()
	}
	if key.Source.IsValid() {
		source = key.Source.String()
	}
	return key.Interface + "/" + group + "/" + source
}

func demo(args []string) error {
	flags := flag.NewFlagSet("demo", flag.ContinueOnError)
	asJSON := flags.Bool("json", false, "emit JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	now := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	clock := queries.NewManualClock(now)
	sink := forward.NewMemorySink()
	service, err := groupferry.New(groupferry.ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink})
	if err != nil {
		return err
	}
	group := netip.MustParseAddr("239.35.0.1")
	sourceA := netip.MustParseAddr("192.0.2.10")
	sourceB := netip.MustParseAddr("192.0.2.11")
	for index, receiver := range []string{"alpha", "beta"} {
		sources := []netip.Addr{sourceA}
		if index == 1 {
			sources = []netip.Addr{sourceB}
		}
		_, err := service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: receiver, Sequence: 1, Generation: 1, SentAt: now}, Records: []control.Record{{Type: control.RecordInclude, Group: group, Sources: sources, Lease: time.Minute}}})
		if err != nil {
			return err
		}
	}
	plan, err := service.PublishPlan("lab0", group, sourceA)
	if err != nil {
		return err
	}
	result, report, err := service.Send(forward.Datagram{ID: "demo-1", Interface: "lab0", Group: group, Source: sourceA, Payload: []byte("hello group"), ReceivedAt: now})
	if err != nil {
		return err
	}
	output := map[string]any{"plan": plan, "result": result, "report": report, "alpha_packets": len(sink.Messages("alpha")), "beta_packets": len(sink.Messages("beta"))}
	if *asJSON {
		encoded, _ := json.MarshalIndent(output, "", "  ")
		fmt.Println(string(encoded))
	} else {
		fmt.Printf("plan=%d recipients=%d alpha=%d beta=%d gaps=%d\n", plan.Generation, len(plan.Recipients), len(sink.Messages("alpha")), len(sink.Messages("beta")), len(report.Gaps))
	}
	return nil
}

func decode(args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("decode requires one frame path")
	}
	data, err := os.ReadFile(args[0])
	if err != nil {
		return err
	}
	message, err := control.Decode(data)
	if err != nil {
		return err
	}
	encoded, _ := json.MarshalIndent(message, "", "  ")
	fmt.Println(string(encoded))
	return nil
}
