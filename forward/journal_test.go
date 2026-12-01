package forward

import (
	"os"
	"path/filepath"
	"testing"
)

func TestJournalRecoverRepairsCorruptTailLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "receipts.jsonl")
	journal, err := NewJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	receipts := []Receipt{
		{DatagramID: "d1", PlanGeneration: 1, Receiver: "alpha", Status: ReceiptDelivered},
		{DatagramID: "d1", PlanGeneration: 1, Receiver: "beta", Status: ReceiptDelivered},
		{DatagramID: "d2", PlanGeneration: 1, Receiver: "alpha", Status: ReceiptFailed, Error: "closed"},
	}
	if err := journal.Append(receipts); err != nil {
		t.Fatal(err)
	}
	tail, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tail.WriteString("{this is not json\n"); err != nil {
		t.Fatal(err)
	}
	if err := tail.Close(); err != nil {
		t.Fatal(err)
	}

	got, recovery, err := journal.Recover()
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if recovery.Recovered != 3 || recovery.CorruptLine != 4 || !recovery.Repaired {
		t.Fatalf("recovery=%+v", recovery)
	}
	if len(got) != 3 || got[2].Receiver != "alpha" || got[2].Status != ReceiptFailed {
		t.Fatalf("recovered receipts=%#v", got)
	}

	// The repaired journal accepts new appends and ReadAll sees the full prefix.
	if err := journal.Append([]Receipt{{DatagramID: "d3", PlanGeneration: 1, Receiver: "alpha", Status: ReceiptDelivered}}); err != nil {
		t.Fatal(err)
	}
	all, err := journal.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll after repair: %v", err)
	}
	if len(all) != 4 || all[3].DatagramID != "d3" {
		t.Fatalf("ReadAll=%#v", all)
	}
}

func TestJournalRecoverTruncatedLastLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "receipts.jsonl")
	journal, err := NewJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := journal.Append([]Receipt{
		{DatagramID: "d1", PlanGeneration: 1, Receiver: "alpha", Status: ReceiptDelivered},
		{DatagramID: "d2", PlanGeneration: 1, Receiver: "beta", Status: ReceiptDelivered, Error: "x"},
	}); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, info.Size()-30); err != nil {
		t.Fatal(err)
	}
	got, recovery, err := journal.Recover()
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if recovery.Recovered != 1 || !recovery.Repaired {
		t.Fatalf("recovery=%+v", recovery)
	}
	if len(got) != 1 || got[0].DatagramID != "d1" {
		t.Fatalf("got=%#v", got)
	}
}

func TestJournalRotateKeepsGenerationsInSeparateSegments(t *testing.T) {
	path := filepath.Join(t.TempDir(), "receipts.jsonl")
	journal, err := NewJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := journal.Append([]Receipt{{DatagramID: "d1", PlanGeneration: 1, Receiver: "alpha", Status: ReceiptDelivered}}); err != nil {
		t.Fatal(err)
	}
	rotated, err := journal.Rotate()
	if err != nil || rotated == "" {
		t.Fatalf("Rotate path=%q err=%v", rotated, err)
	}
	if err := journal.Append([]Receipt{{DatagramID: "d2", PlanGeneration: 2, Receiver: "alpha", Status: ReceiptDelivered}}); err != nil {
		t.Fatal(err)
	}
	active, err := journal.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 1 || active[0].DatagramID != "d2" || active[0].PlanGeneration != 2 {
		t.Fatalf("active segment=%#v", active)
	}
	old, err := ReadJournalSegment(rotated)
	if err != nil {
		t.Fatal(err)
	}
	if len(old) != 1 || old[0].DatagramID != "d1" || old[0].PlanGeneration != 1 {
		t.Fatalf("rotated segment=%#v", old)
	}
	// Rotating a journal whose file does not exist yet is a no-op.
	missing, err := NewJournal(filepath.Join(t.TempDir(), "absent.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := missing.Rotate(); err != nil {
		t.Fatalf("rotate missing: %v", err)
	}
}
