package monitor

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"groupferry/filters"
	"groupferry/forward"
)

// Retention errors and lookup statuses. A purged datagram is a deliberate,
// observable answer ("beyond retention"), never an empty reconciliation that
// could be read as "no missing delivery".
var (
	// ErrBeyondRetention marks evidence that was actively removed by retention
	// cleanup. The returned *BeyondRetentionError carries the removal tombstone.
	ErrBeyondRetention = errors.New("monitor: reconciliation evidence is beyond retention")
	// ErrEvidenceNotFound means no conclusion was ever recorded for the id.
	ErrEvidenceNotFound = errors.New("monitor: reconciliation evidence not found")
	// ErrArchiveClosed is returned after Close.
	ErrArchiveClosed = errors.New("monitor: reconciliation archive is closed")
)

// LookupStatus is the explicit answer to an investigation read-back.
type LookupStatus string

const (
	// LookupRetained means the coherent conclusion bundle is still on disk.
	LookupRetained LookupStatus = "retained"
	// LookupBeyondRetention means the records existed but were actively purged.
	LookupBeyondRetention LookupStatus = "beyond-retention"
	// LookupNotFound means this datagram was never recorded in the archive.
	LookupNotFound LookupStatus = "not-found"
)

// Semantic aliases for callers that prefer the "expired" vocabulary.
const (
	StatusRetained        = LookupRetained
	StatusBeyondRetention = LookupBeyondRetention
	StatusNotFound        = LookupNotFound
)

// RetentionPolicy controls when ended reconciliation ranges are cleaned.
type RetentionPolicy struct {
	// MaxAge is the grace period after a scope is ended before its evidence is
	// purged. Zero makes ended scopes immediately eligible.
	MaxAge time.Duration `json:"max_age"`
	// MaxRecordAge, when positive, additionally makes individual records
	// eligible once they are older than this, even without an explicit scope
	// end. Datagrams with an active investigation hold are always skipped.
	MaxRecordAge time.Duration `json:"max_record_age,omitempty"`
}

// RetentionConfig is an alias for callers using the config vocabulary.
type RetentionConfig = RetentionPolicy

// DefaultRetentionPolicy keeps ended ranges for seven days.
func DefaultRetentionPolicy() RetentionPolicy {
	return RetentionPolicy{MaxAge: 7 * 24 * time.Hour}
}

// BeyondRetentionError is returned by Investigate for actively purged records.
type BeyondRetentionError struct {
	Tombstone Tombstone `json:"tombstone"`
}

func (e *BeyondRetentionError) Error() string {
	return fmt.Sprintf("%s: datagram %q scope %s generation %d purged at %s",
		ErrBeyondRetention, e.Tombstone.DatagramID, scopeString(e.Tombstone.Scope),
		e.Tombstone.PlanGeneration, e.Tombstone.PurgedAt.Format(time.RFC3339))
}

// Is lets errors.Is(err, ErrBeyondRetention) match.
func (e *BeyondRetentionError) Is(target error) bool { return target == ErrBeyondRetention }

// Evidence is the coherent read-back bundle for one investigated datagram:
// the immutable plan as published at reconciliation time, every per-endpoint
// receipt bound to that plan generation, and the classified gaps. All three
// come from one conclusion record, so rotation can never mix generations.
type Evidence struct {
	DatagramID     string            `json:"datagram_id"`
	Sequence       uint64            `json:"sequence"`
	Segment        string            `json:"segment,omitempty"`
	RecordedAt     time.Time         `json:"recorded_at"`
	Scope          filters.PlanKey   `json:"scope"`
	PlanGeneration uint64            `json:"plan_generation"`
	Plan           filters.Plan      `json:"plan"`
	Receipts       []forward.Receipt `json:"receipts"`
	Report         Report            `json:"report"`
}

// Tombstone is the durable proof that a datagram's evidence existed and was
// actively removed by retention. Tombstone frames are never purged themselves.
type Tombstone struct {
	DatagramID     string          `json:"datagram_id"`
	Sequence       uint64          `json:"tombstone_sequence"`
	Scope          filters.PlanKey `json:"scope"`
	PlanGeneration uint64          `json:"plan_generation"`
	RecordedAt     time.Time       `json:"recorded_at"`
	PurgedAt       time.Time       `json:"purged_at"`
	Reason         string          `json:"reason"`
}

// LookupResult is the explicit answer from Lookup. It never synthesizes an
// empty report for purged or unknown datagrams.
type LookupResult struct {
	Status    LookupStatus `json:"status"`
	Evidence  *Evidence    `json:"evidence,omitempty"`
	Tombstone *Tombstone   `json:"tombstone,omitempty"`
	Message   string       `json:"message,omitempty"`
}

// Hold pins a datagram's evidence against retention cleanup while an
// investigation is in progress.
type Hold struct {
	DatagramID string    `json:"datagram_id"`
	OpenedAt   time.Time `json:"opened_at"`
	Reason     string    `json:"reason,omitempty"`
}

// ScopeState tracks the lifecycle of one reconciliation range (interface,
// group, source).
type ScopeState struct {
	Key       filters.PlanKey `json:"key"`
	EndedAt   *time.Time      `json:"ended_at,omitempty"`
	EndReason string          `json:"end_reason,omitempty"`
	PurgedAt  *time.Time      `json:"purged_at,omitempty"`
}

// TailTruncation reports a repaired corrupt tail.
type TailTruncation struct {
	Segment   string `json:"segment"`
	Offset    int64  `json:"offset"`
	LostBytes int64  `json:"lost_bytes"`
	Reason    string `json:"reason"`
}

// RecoveryReport describes the prefix recovered from the segment log.
type RecoveryReport struct {
	Segments         int              `json:"segments"`
	FramesRecovered  int              `json:"frames_recovered"`
	Conclusions      int              `json:"conclusions"`
	LastSequence     uint64           `json:"last_sequence"`
	LastDatagramID   string           `json:"last_datagram_id,omitempty"`
	LastConclusionAt time.Time        `json:"last_conclusion_at,omitempty"`
	Truncations      []TailTruncation `json:"truncations,omitempty"`
	Repaired         bool             `json:"repaired"`
	Warnings         []string         `json:"warnings,omitempty"`
}

// PurgeReport summarizes one retention sweep.
type PurgeReport struct {
	EvaluatedAt       time.Time `json:"evaluated_at"`
	ScopesConsidered  int       `json:"scopes_considered"`
	ScopesPurged      int       `json:"scopes_purged"`
	ConclusionsPurged int       `json:"conclusions_purged"`
	HeldSkipped       int       `json:"held_skipped"`
	TombstonesWritten int       `json:"tombstones_written"`
	SegmentsRemoved   int       `json:"segments_removed"`
	SegmentsRewritten int       `json:"segments_rewritten"`
	BytesReclaimed    int64     `json:"bytes_reclaimed"`
	PurgedDatagrams   []string  `json:"purged_datagrams,omitempty"`
}

// ArchiveStats is a point-in-time operational view.
type ArchiveStats struct {
	Dir           string          `json:"dir"`
	Segments      int             `json:"segments"`
	ActiveSegment string          `json:"active_segment"`
	Conclusions   int             `json:"conclusions"`
	Holds         int             `json:"holds"`
	Tombstones    int             `json:"tombstones"`
	EndedScopes   int             `json:"ended_scopes"`
	LastSequence  uint64          `json:"last_sequence"`
	ActiveBytes   int64           `json:"active_bytes"`
	Retention     RetentionPolicy `json:"retention"`
}

// ArchiveOption configures an Archive.
type ArchiveOption func(*Archive)

// WithRetention sets the retention policy.
func WithRetention(policy RetentionPolicy) ArchiveOption {
	return func(a *Archive) { a.policy = policy }
}

// WithSegmentMaxBytes sets the size threshold that triggers segment rotation.
// A non-positive value keeps the default 4 MiB.
func WithSegmentMaxBytes(maxBytes int64) ArchiveOption {
	return func(a *Archive) {
		if maxBytes > 0 {
			a.maxSegmentBytes = maxBytes
		}
	}
}

// WithClock injects the clock used for record timestamps and scope lifecycle.
func WithClock(clock func() time.Time) ArchiveOption {
	return func(a *Archive) {
		if clock != nil {
			a.clock = clock
		}
	}
}

// Archive is a retention-managed, generation-fenced reconciliation evidence
// log. All public methods are safe for concurrent use.
type Archive struct {
	dir         string
	segmentsDir string

	mu              sync.Mutex
	policy          RetentionPolicy
	clock           func() time.Time
	maxSegmentBytes int64

	segmentIndex int
	activeName   string
	activeBytes  int64
	nextSeq      uint64

	conclusions      []*storedConclusion
	latestByDatagram map[string]*storedConclusion
	scopes           map[string]*ScopeState
	holds            map[string]Hold
	tombstones       map[string]*Tombstone

	lastRecovery RecoveryReport
	closed       bool
}

// NewArchive opens (and if needed creates) the archive directory and performs
// recovery: corrupt segment tails are truncated and the last complete
// conclusion prefix is loaded.
func NewArchive(dir string, opts ...ArchiveOption) (*Archive, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("archive directory is required")
	}
	segmentsDir := filepath.Join(dir, "segments")
	if err := os.MkdirAll(segmentsDir, 0o755); err != nil {
		return nil, err
	}
	a := &Archive{
		dir:              dir,
		segmentsDir:      segmentsDir,
		policy:           DefaultRetentionPolicy(),
		clock:            func() time.Time { return time.Now().UTC() },
		maxSegmentBytes:  4 << 20,
		latestByDatagram: make(map[string]*storedConclusion),
		scopes:           make(map[string]*ScopeState),
		holds:            make(map[string]Hold),
		tombstones:       make(map[string]*Tombstone),
	}
	for _, opt := range opts {
		opt(a)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, err := a.rebuildLocked(); err != nil {
		return nil, err
	}
	return a, nil
}

// OpenArchive is the default-options constructor (alias of NewArchive).
func OpenArchive(dir string) (*Archive, error) { return NewArchive(dir) }

// NewRetentionLog constructs an archive with an explicit retention policy and
// real wall clock. It is the policy-first constructor for retention callers.
func NewRetentionLog(dir string, policy RetentionPolicy) (*Archive, error) {
	return NewArchive(dir, WithRetention(policy))
}

// Dir returns the archive root directory.
func (a *Archive) Dir() string { return a.dir }

// Recovery returns the report from the most recent recovery scan.
func (a *Archive) Recovery() RecoveryReport {
	a.mu.Lock()
	defer a.mu.Unlock()
	return cloneRecovery(a.lastRecovery)
}

// Recover re-scans every segment, repairs any newly visible corrupt tail and
// rebuilds the in-memory index from the provably complete prefix.
func (a *Archive) Recover() (*RecoveryReport, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	report, err := a.rebuildLocked()
	if err != nil {
		return nil, err
	}
	copy := cloneRecovery(*report)
	return &copy, nil
}

// Record appends one complete reconciliation conclusion for datagramID: the
// immutable plan, the per-endpoint receipts produced for that plan generation
// and the report carrying classified gaps. This is the primary write path.
func (a *Archive) Record(datagramID string, report Report, receipts []forward.Receipt) (uint64, error) {
	if datagramID == "" {
		return 0, errors.New("datagram id is required")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return 0, ErrArchiveClosed
	}

	plan := filters.ClonePlan(report.Plan)
	plan.Key = normalizePlanKey(plan.Key)
	gaps := append([]Gap(nil), report.Gaps...)
	clonedReport := Report{GeneratedAt: report.GeneratedAt, Plan: plan, Gaps: gaps, Delivered: report.Delivered, Expected: report.Expected}
	clonedReceipts := append([]forward.Receipt(nil), receipts...)
	for i := range clonedReceipts {
		clonedReceipts[i].Group = clonedReceipts[i].Group.Unmap()
		clonedReceipts[i].Source = clonedReceipts[i].Source.Unmap()
	}
	recordedAt := clonedReport.GeneratedAt
	if recordedAt.IsZero() {
		recordedAt = a.clock()
	}
	if plan.Generation == 0 {
		plan.Generation = 1
	}

	seq := a.nextSeq + 1
	rec := &storedConclusion{
		Seq:            seq,
		DatagramID:     datagramID,
		RecordedAt:     recordedAt.UTC(),
		Scope:          plan.Key,
		PlanGeneration: plan.Generation,
		Report:         clonedReport,
		Receipts:       clonedReceipts,
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return 0, err
	}
	if err := a.writeFrameLocked(frameConclusion, payload); err != nil {
		return 0, err
	}
	a.nextSeq = seq
	rec.Segment = a.activeName
	a.applyConclusionLocked(rec)
	return seq, nil
}

// AppendConclusion is an alias for Record with the same signature.
func (a *Archive) AppendConclusion(datagramID string, report Report, receipts []forward.Receipt) (uint64, error) {
	return a.Record(datagramID, report, receipts)
}

// Investigate returns the coherent evidence bundle for datagramID.
//
// A retained record returns its plan/receipts/gaps bundle. An actively purged
// record returns *BeyondRetentionError wrapping its tombstone; callers must
// present that as "beyond retention" rather than as a clean reconciliation.
// A datagram never recorded returns ErrEvidenceNotFound.
func (a *Archive) Investigate(datagramID string) (*Evidence, error) {
	result := a.Lookup(datagramID)
	switch result.Status {
	case LookupRetained:
		return result.Evidence, nil
	case LookupBeyondRetention:
		return nil, &BeyondRetentionError{Tombstone: *result.Tombstone}
	default:
		return nil, fmt.Errorf("%w: %s", ErrEvidenceNotFound, datagramID)
	}
}

// InvestigateGeneration returns the evidence for datagramID exactly at the
// requested plan generation. Rotation and retries across generations can never
// satisfy a generation-pinned read with another era's evidence.
func (a *Archive) InvestigateGeneration(datagramID string, generation uint64) (*Evidence, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for i := len(a.conclusions) - 1; i >= 0; i-- {
		c := a.conclusions[i]
		if c.DatagramID == datagramID && c.PlanGeneration == generation {
			return c.evidence(), nil
		}
	}
	if tb, ok := a.tombstones[datagramID]; ok {
		return nil, &BeyondRetentionError{Tombstone: *tb}
	}
	return nil, fmt.Errorf("%w: datagram %s generation %d", ErrEvidenceNotFound, datagramID, generation)
}

// Lookup returns the explicit status answer for a datagram. It never returns
// a zero-gap synthetic report for missing or purged evidence.
func (a *Archive) Lookup(datagramID string) LookupResult {
	a.mu.Lock()
	defer a.mu.Unlock()
	if c, ok := a.latestByDatagram[datagramID]; ok {
		return LookupResult{Status: LookupRetained, Evidence: c.evidence()}
	}
	if tb, ok := a.tombstones[datagramID]; ok {
		copy := *tb
		return LookupResult{Status: LookupBeyondRetention, Tombstone: &copy, Message: ErrBeyondRetention.Error()}
	}
	return LookupResult{Status: LookupNotFound, Message: fmt.Sprintf("no reconciliation evidence for datagram %q", datagramID)}
}

// LastConclusion returns the most recent provably complete conclusion in the
// recovered prefix. After a corrupt-tail recovery this is the last conclusion
// before the damaged suffix.
func (a *Archive) LastConclusion() (*Evidence, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.conclusions) == 0 {
		return nil, false
	}
	return a.conclusions[len(a.conclusions)-1].evidence(), true
}

// OpenInvestigation places a hold on datagramID: retention sweeps skip its
// evidence until CloseInvestigation. Holds are durable frames.
func (a *Archive) OpenInvestigation(datagramID string) error {
	return a.addHold(datagramID, "active investigation")
}

// Hold is the short alias for OpenInvestigation.
func (a *Archive) Hold(datagramID string) error { return a.OpenInvestigation(datagramID) }

// Pin is another alias for OpenInvestigation.
func (a *Archive) Pin(datagramID string) error { return a.OpenInvestigation(datagramID) }

func (a *Archive) addHold(datagramID, reason string) error {
	if strings.TrimSpace(datagramID) == "" {
		return errors.New("datagram id is required")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrArchiveClosed
	}
	at := a.clock().UTC()
	seq := a.nextSeq + 1
	payload, err := json.Marshal(holdFrame{Kind: "hold", Seq: seq, At: at, DatagramID: datagramID, Reason: reason})
	if err != nil {
		return err
	}
	if err := a.writeFrameLocked(frameHold, payload); err != nil {
		return err
	}
	a.nextSeq = seq
	a.applyHoldLocked(holdFrame{Seq: seq, At: at, DatagramID: datagramID, Reason: reason})
	return nil
}

// CloseInvestigation releases a hold so the datagram becomes purge-eligible.
func (a *Archive) CloseInvestigation(datagramID string) error {
	if strings.TrimSpace(datagramID) == "" {
		return errors.New("datagram id is required")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrArchiveClosed
	}
	at := a.clock().UTC()
	seq := a.nextSeq + 1
	payload, err := json.Marshal(releaseFrame{Kind: "release", Seq: seq, At: at, DatagramID: datagramID})
	if err != nil {
		return err
	}
	if err := a.writeFrameLocked(frameRelease, payload); err != nil {
		return err
	}
	a.nextSeq = seq
	delete(a.holds, datagramID)
	return nil
}

// ReleaseHold is an alias for CloseInvestigation.
func (a *Archive) ReleaseHold(datagramID string) error { return a.CloseInvestigation(datagramID) }

// EndScope marks a reconciliation range (interface/group/source) as ended.
// Evidence of ended ranges becomes eligible for retention after MaxAge.
func (a *Archive) EndScope(key filters.PlanKey, reason string) error {
	key = normalizePlanKey(key)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrArchiveClosed
	}
	at := a.clock().UTC()
	seq := a.nextSeq + 1
	payload, err := json.Marshal(scopeEndFrame{Kind: "scope-end", Seq: seq, At: at, Reason: reason, Scope: key})
	if err != nil {
		return err
	}
	if err := a.writeFrameLocked(frameScopeEnd, payload); err != nil {
		return err
	}
	a.nextSeq = seq
	a.applyScopeEndLocked(scopeEndFrame{Seq: seq, At: at, Reason: reason, Scope: key})
	return nil
}

// CloseScope is the alias for EndScope with a default reason.
func (a *Archive) CloseScope(key filters.PlanKey) error {
	return a.EndScope(key, "scope closed")
}

// Rotate seals the current segment by starting a fresh one. All later frames
// go to the new segment; existing evidence stays in its original segment and
// every read is served from the record that owns it.
func (a *Archive) Rotate() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrArchiveClosed
	}
	return a.rotateLocked()
}

// RotateSegment is an alias for Rotate.
func (a *Archive) RotateSegment() error { return a.Rotate() }

// Purge runs the retention sweep at now. Ended scopes past MaxAge (and records
// past MaxRecordAge when configured) are compacted out of the segments; held
// datagrams are skipped; durable tombstones are written first so every later
// lookup answers "beyond retention".
func (a *Archive) Purge(now time.Time) (PurgeReport, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return PurgeReport{}, ErrArchiveClosed
	}
	if now.IsZero() {
		now = a.clock()
	}
	now = now.UTC()
	report := PurgeReport{EvaluatedAt: now, PurgedDatagrams: []string{}}

	purgeSet := make(map[string]*Tombstone)
	scopeTombstones := make(map[string]int)

	for keyString, state := range a.scopes {
		report.ScopesConsidered++
		endedEligible := false
		if state.EndedAt != nil && a.policy.MaxAge >= 0 && !state.EndedAt.After(now.Add(-a.policy.MaxAge)) {
			endedEligible = true
		}
		for _, c := range a.conclusions {
			if scopeKeyOf(c.Scope) != keyString {
				continue
			}
			if _, held := a.holds[c.DatagramID]; held {
				report.HeldSkipped++
				continue
			}
			if _, already := a.tombstones[c.DatagramID]; already {
				continue
			}
			ageEligible := endedEligible
			if !ageEligible && a.policy.MaxRecordAge > 0 && !c.RecordedAt.After(now.Add(-a.policy.MaxRecordAge)) {
				ageEligible = true
			}
			if !ageEligible {
				continue
			}
			reason := "ended-scope-retention"
			if !endedEligible {
				reason = "record-age-retention"
			}
			tb := &Tombstone{
				DatagramID:     c.DatagramID,
				Scope:          c.Scope,
				PlanGeneration: c.PlanGeneration,
				RecordedAt:     c.RecordedAt,
				PurgedAt:       now,
				Reason:         reason,
			}
			purgeSet[c.DatagramID] = tb
			scopeTombstones[keyString]++
		}
	}

	if len(purgeSet) == 0 {
		return report, nil
	}

	// 1) Durable tombstones first. If the process dies between this and
	//    compaction, the evidence is still readable but the removal intent is
	//    recorded; after compaction the tombstones are the authoritative answer.
	ids := make([]string, 0, len(purgeSet))
	for id := range purgeSet {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		tb := purgeSet[id]
		seq := a.nextSeq + 1
		tb.Sequence = seq
		payload, err := json.Marshal(tombstoneFrame{Kind: "tombstone", Seq: seq, At: now, Tombstone: *tb})
		if err != nil {
			return report, err
		}
		if err := a.writeFrameLocked(frameTombstone, payload); err != nil {
			return report, err
		}
		a.nextSeq = seq
		a.applyTombstoneLocked(tombstoneFrame{Kind: "tombstone", Seq: seq, At: now, Tombstone: *tb})
		report.TombstonesWritten++
	}

	// 2) Compact every segment, dropping conclusion frames whose datagram is
	//    being purged. All control frames (including the new tombstones) are
	//    preserved. Rewrites are atomic temp-file + rename.
	names, err := a.segmentNamesLocked()
	if err != nil {
		return report, err
	}
	purgedIDs := make(map[string]struct{}, len(purgeSet))
	for id := range purgeSet {
		purgedIDs[id] = struct{}{}
	}
	for _, name := range names {
		path := filepath.Join(a.segmentsDir, name)
		oldInfo, err := os.Stat(path)
		if err != nil {
			return report, err
		}
		frames, trunc, err := scanSegment(path)
		if err != nil {
			return report, err
		}
		if trunc != nil {
			// Recovery already repaired this segment during scan; include the
			// repaired prefix in the compaction below.
			a.lastRecovery.Truncations = append(a.lastRecovery.Truncations, TailTruncation{
				Segment: trunc.Segment, Offset: trunc.Offset, LostBytes: trunc.LostBytes, Reason: trunc.Reason,
			})
			a.lastRecovery.Repaired = true
		}
		kept := make([]scannedFrame, 0, len(frames))
		dropped := 0
		for _, fr := range frames {
			if fr.kind == frameConclusion {
				var c storedConclusion
				if err := json.Unmarshal(fr.payload, &c); err != nil {
					// Unreadable conclusion in a checksum-valid frame: keep it
					// rather than destroy evidence we cannot classify.
					kept = append(kept, fr)
					continue
				}
				if _, ok := purgedIDs[c.DatagramID]; ok {
					dropped++
					continue
				}
			}
			kept = append(kept, fr)
		}
		if dropped == 0 {
			continue
		}
		if len(kept) == 0 {
			if err := os.Remove(path); err != nil {
				return report, err
			}
			report.SegmentsRemoved++
			report.BytesReclaimed += oldInfo.Size()
			if a.activeName == name {
				a.activeName = ""
				a.activeBytes = 0
			}
			continue
		}
		newSize, err := a.rewriteSegmentLocked(name, kept)
		if err != nil {
			return report, err
		}
		report.SegmentsRewritten++
		report.BytesReclaimed += oldInfo.Size() - newSize
		if a.activeName == name {
			a.activeBytes = newSize
		}
		report.ConclusionsPurged += dropped
	}

	// 3) Update the in-memory index and scope lifecycle.
	remaining := a.conclusions[:0]
	for _, c := range a.conclusions {
		if _, ok := purgedIDs[c.DatagramID]; ok {
			continue
		}
		remaining = append(remaining, c)
	}
	a.conclusions = remaining
	a.latestByDatagram = make(map[string]*storedConclusion, len(a.conclusions))
	for _, c := range a.conclusions {
		a.latestByDatagram[c.DatagramID] = c
	}
	for keyString, count := range scopeTombstones {
		state := a.scopes[keyString]
		if state == nil {
			continue
		}
		stillHasEvidence := false
		for _, c := range a.conclusions {
			if scopeKeyOf(c.Scope) == keyString {
				stillHasEvidence = true
				break
			}
		}
		if !stillHasEvidence {
			purgedAt := now
			state.PurgedAt = &purgedAt
			report.ScopesPurged++
		}
		_ = count
	}
	for id := range purgeSet {
		report.PurgedDatagrams = append(report.PurgedDatagrams, id)
	}
	sort.Strings(report.PurgedDatagrams)
	return report, nil
}

// Cleanup is an alias for Purge using the retention vocabulary.
func (a *Archive) Cleanup(now time.Time) (PurgeReport, error) { return a.Purge(now) }

// ApplyRetention is an alias for Purge.
func (a *Archive) ApplyRetention(now time.Time) (PurgeReport, error) { return a.Purge(now) }

// Reap is a short alias for Purge.
func (a *Archive) Reap(now time.Time) (PurgeReport, error) { return a.Purge(now) }

// Stats returns an operational snapshot.
func (a *Archive) Stats() ArchiveStats {
	a.mu.Lock()
	defer a.mu.Unlock()
	names, _ := a.segmentNamesLocked()
	ended := 0
	for _, st := range a.scopes {
		if st.EndedAt != nil {
			ended++
		}
	}
	return ArchiveStats{
		Dir: a.dir, Segments: len(names), ActiveSegment: a.activeName,
		Conclusions: len(a.conclusions), Holds: len(a.holds), Tombstones: len(a.tombstones),
		EndedScopes: ended, LastSequence: a.nextSeq, ActiveBytes: a.activeBytes, Retention: a.policy,
	}
}

// Holds returns the active investigation holds.
func (a *Archive) Holds() []Hold {
	a.mu.Lock()
	defer a.mu.Unlock()
	result := make([]Hold, 0, len(a.holds))
	for _, hold := range a.holds {
		result = append(result, hold)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].DatagramID < result[j].DatagramID })
	return result
}

// Tombstones returns all active retention tombstones.
func (a *Archive) Tombstones() []Tombstone {
	a.mu.Lock()
	defer a.mu.Unlock()
	result := make([]Tombstone, 0, len(a.tombstones))
	for _, tb := range a.tombstones {
		result = append(result, *tb)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].DatagramID < result[j].DatagramID })
	return result
}

// Scopes returns the tracked reconciliation ranges.
func (a *Archive) Scopes() []ScopeState {
	a.mu.Lock()
	defer a.mu.Unlock()
	result := make([]ScopeState, 0, len(a.scopes))
	for _, st := range a.scopes {
		copy := *st
		if st.EndedAt != nil {
			t := *st.EndedAt
			copy.EndedAt = &t
		}
		if st.PurgedAt != nil {
			t := *st.PurgedAt
			copy.PurgedAt = &t
		}
		result = append(result, copy)
	}
	sort.Slice(result, func(i, j int) bool { return scopeKeyOf(result[i].Key) < scopeKeyOf(result[j].Key) })
	return result
}

// SegmentNames returns the current segment file names in order.
func (a *Archive) SegmentNames() ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.segmentNamesLocked()
}

// Close marks the archive closed. Files are opened per write, so there is no
// handle to flush; this only rejects further writes.
func (a *Archive) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closed = true
	return nil
}

// ---------- internal mechanics ----------

func (a *Archive) segmentNamesLocked() ([]string, error) {
	entries, err := os.ReadDir(a.segmentsDir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, segmentPrefix) && strings.HasSuffix(name, segmentSuffix) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names, nil
}

func (a *Archive) rotateLocked() error {
	a.segmentIndex++
	name := fmt.Sprintf(segmentFormat, a.segmentIndex)
	path := filepath.Join(a.segmentsDir, name)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		a.segmentIndex--
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	a.activeName = name
	a.activeBytes = 0
	return nil
}

func (a *Archive) writeFrameLocked(kind byte, payload []byte) error {
	if a.closed {
		return ErrArchiveClosed
	}
	frame, err := encodeFrame(kind, payload)
	if err != nil {
		return err
	}
	if a.activeName == "" {
		if err := a.rotateLocked(); err != nil {
			return err
		}
	} else if a.maxSegmentBytes > 0 && a.activeBytes > 0 && a.activeBytes+int64(len(frame)) > a.maxSegmentBytes {
		if err := a.rotateLocked(); err != nil {
			return err
		}
	}
	path := filepath.Join(a.segmentsDir, a.activeName)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(frame); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	a.activeBytes += int64(len(frame))
	return nil
}

// rewriteSegmentLocked replaces name with a compacted frame stream via a
// temp file and atomic rename, returning the new file size.
func (a *Archive) rewriteSegmentLocked(name string, frames []scannedFrame) (int64, error) {
	path := filepath.Join(a.segmentsDir, name)
	tmp, err := os.CreateTemp(a.segmentsDir, ".compact-*.tmp")
	if err != nil {
		return 0, err
	}
	tmpPath := tmp.Name()
	committed := false
	defer func() {
		_ = tmp.Close()
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()
	for _, fr := range frames {
		frame, err := encodeFrame(fr.kind, fr.payload)
		if err != nil {
			return 0, err
		}
		if _, err := tmp.Write(frame); err != nil {
			return 0, err
		}
	}
	if err := tmp.Sync(); err != nil {
		return 0, err
	}
	if err := tmp.Close(); err != nil {
		return 0, err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return 0, err
	}
	committed = true
	if err := syncDirectory(a.segmentsDir); err != nil {
		return 0, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (a *Archive) rebuildLocked() (*RecoveryReport, error) {
	a.conclusions = nil
	a.latestByDatagram = make(map[string]*storedConclusion)
	a.scopes = make(map[string]*ScopeState)
	a.holds = make(map[string]Hold)
	a.tombstones = make(map[string]*Tombstone)
	a.nextSeq = 0
	a.segmentIndex = 0
	a.activeName = ""
	a.activeBytes = 0
	a.lastRecovery = RecoveryReport{Truncations: []TailTruncation{}}

	names, err := a.segmentNamesLocked()
	if err != nil {
		return &a.lastRecovery, err
	}
	report := RecoveryReport{Segments: len(names), Truncations: []TailTruncation{}}
	for position, name := range names {
		path := filepath.Join(a.segmentsDir, name)
		if index, ok := segmentIndex(name); ok && index > a.segmentIndex {
			a.segmentIndex = index
		}
		info, err := os.Stat(path)
		if err != nil {
			return &report, err
		}
		frames, trunc, err := scanSegment(path)
		if err != nil {
			return &report, err
		}
		if trunc != nil {
			report.Truncations = append(report.Truncations, TailTruncation{
				Segment: trunc.Segment, Offset: trunc.Offset, LostBytes: trunc.LostBytes, Reason: trunc.Reason,
			})
			report.Repaired = true
		}
		if position == len(names)-1 {
			a.activeName = name
			a.activeBytes = info.Size()
		}
		for _, fr := range frames {
			report.FramesRecovered++
			var meta struct {
				Seq uint64 `json:"seq"`
			}
			if err := json.Unmarshal(fr.payload, &meta); err == nil && meta.Seq > a.nextSeq {
				a.nextSeq = meta.Seq
			}
			switch fr.kind {
			case frameConclusion:
				var c storedConclusion
				if err := json.Unmarshal(fr.payload, &c); err != nil {
					report.Warnings = append(report.Warnings, fmt.Sprintf("segment %s: unreadable conclusion: %v", name, err))
					continue
				}
				c.Segment = name
				a.applyConclusionLocked(&c)
				report.Conclusions++
				if c.Seq >= report.LastSequence {
					report.LastSequence = c.Seq
					report.LastDatagramID = c.DatagramID
					report.LastConclusionAt = c.RecordedAt
				}
			case frameScopeEnd:
				var f scopeEndFrame
				if err := json.Unmarshal(fr.payload, &f); err != nil {
					report.Warnings = append(report.Warnings, fmt.Sprintf("segment %s: unreadable scope-end: %v", name, err))
					continue
				}
				a.applyScopeEndLocked(f)
			case frameHold:
				var f holdFrame
				if err := json.Unmarshal(fr.payload, &f); err != nil {
					report.Warnings = append(report.Warnings, fmt.Sprintf("segment %s: unreadable hold: %v", name, err))
					continue
				}
				a.applyHoldLocked(f)
			case frameRelease:
				var f releaseFrame
				if err := json.Unmarshal(fr.payload, &f); err != nil {
					report.Warnings = append(report.Warnings, fmt.Sprintf("segment %s: unreadable release: %v", name, err))
					continue
				}
				delete(a.holds, f.DatagramID)
			case frameTombstone:
				var f tombstoneFrame
				if err := json.Unmarshal(fr.payload, &f); err != nil {
					report.Warnings = append(report.Warnings, fmt.Sprintf("segment %s: unreadable tombstone: %v", name, err))
					continue
				}
				a.applyTombstoneLocked(f)
			default:
				report.Warnings = append(report.Warnings, fmt.Sprintf("segment %s: unknown frame kind %d", name, fr.kind))
			}
		}
	}
	if report.Repaired {
		report.Warnings = append(report.Warnings, "corrupt tail repaired; last complete conclusion prefix retained")
	}
	a.lastRecovery = report
	return &report, nil
}

func (a *Archive) applyConclusionLocked(c *storedConclusion) {
	c.Scope = normalizePlanKey(c.Scope)
	c.Report.Plan.Key = c.Scope
	a.conclusions = append(a.conclusions, c)
	a.latestByDatagram[c.DatagramID] = c
	key := scopeKeyOf(c.Scope)
	if _, ok := a.scopes[key]; !ok {
		a.scopes[key] = &ScopeState{Key: c.Scope}
	}
}

func (a *Archive) applyScopeEndLocked(f scopeEndFrame) {
	key := scopeKeyOf(f.Scope)
	state, ok := a.scopes[key]
	if !ok {
		state = &ScopeState{Key: normalizePlanKey(f.Scope)}
		a.scopes[key] = state
	}
	at := f.At.UTC()
	if state.EndedAt == nil || at.After(*state.EndedAt) {
		state.EndedAt = &at
	}
	if f.Reason != "" {
		state.EndReason = f.Reason
	}
}

func (a *Archive) applyHoldLocked(f holdFrame) {
	a.holds[f.DatagramID] = Hold{DatagramID: f.DatagramID, OpenedAt: f.At.UTC(), Reason: f.Reason}
}

func (a *Archive) applyTombstoneLocked(f tombstoneFrame) {
	tb := f.Tombstone
	tb.Scope = normalizePlanKey(tb.Scope)
	a.tombstones[tb.DatagramID] = &tb
}

// ---------- persisted payload shapes ----------

type storedConclusion struct {
	Seq            uint64            `json:"seq"`
	DatagramID     string            `json:"datagram_id"`
	RecordedAt     time.Time         `json:"recorded_at"`
	Scope          filters.PlanKey   `json:"scope"`
	PlanGeneration uint64            `json:"plan_generation"`
	Report         Report            `json:"report"`
	Receipts       []forward.Receipt `json:"receipts"`
	Segment        string            `json:"-"`
}

type scopeEndFrame struct {
	Kind   string          `json:"kind"`
	Seq    uint64          `json:"seq"`
	At     time.Time       `json:"at"`
	Reason string          `json:"reason,omitempty"`
	Scope  filters.PlanKey `json:"scope"`
}

type holdFrame struct {
	Kind       string    `json:"kind"`
	Seq        uint64    `json:"seq"`
	At         time.Time `json:"at"`
	DatagramID string    `json:"datagram_id"`
	Reason     string    `json:"reason,omitempty"`
}

type releaseFrame struct {
	Kind       string    `json:"kind"`
	Seq        uint64    `json:"seq"`
	At         time.Time `json:"at"`
	DatagramID string    `json:"datagram_id"`
}

type tombstoneFrame struct {
	Kind      string    `json:"kind"`
	Seq       uint64    `json:"seq"`
	At        time.Time `json:"at"`
	Tombstone Tombstone `json:"tombstone"`
}

func (c *storedConclusion) evidence() *Evidence {
	report := c.Report
	report.Plan = filters.ClonePlan(c.Report.Plan)
	report.Plan.Key = c.Scope
	report.Gaps = append([]Gap(nil), c.Report.Gaps...)
	return &Evidence{
		DatagramID:     c.DatagramID,
		Sequence:       c.Seq,
		Segment:        c.Segment,
		RecordedAt:     c.RecordedAt,
		Scope:          c.Scope,
		PlanGeneration: c.PlanGeneration,
		Plan:           filters.ClonePlan(report.Plan),
		Receipts:       append([]forward.Receipt(nil), c.Receipts...),
		Report:         report,
	}
}

func normalizePlanKey(key filters.PlanKey) filters.PlanKey {
	if key.Group.IsValid() {
		key.Group = key.Group.Unmap()
	}
	if key.Source.IsValid() {
		key.Source = key.Source.Unmap()
	}
	return key
}

func scopeKeyOf(key filters.PlanKey) string {
	return scopeString(normalizePlanKey(key))
}

func scopeString(key filters.PlanKey) string {
	group, source := "", ""
	if key.Group.IsValid() {
		group = key.Group.String()
	}
	if key.Source.IsValid() {
		source = key.Source.String()
	}
	return key.Interface + "\x00" + group + "\x00" + source
}

func cloneRecovery(in RecoveryReport) RecoveryReport {
	out := in
	if in.Truncations != nil {
		out.Truncations = append([]TailTruncation(nil), in.Truncations...)
	}
	if in.Warnings != nil {
		out.Warnings = append([]string(nil), in.Warnings...)
	}
	return out
}
