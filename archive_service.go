package groupferry

import (
	"errors"
	"time"

	"groupferry/filters"
	"groupferry/monitor"
)

// EvidenceArchive exposes the retention-managed reconciliation archive, or nil
// when the service was configured without an evidence directory.
func (s *Service) EvidenceArchive() *monitor.Archive { return s.Archive }

// InvestigateDatagram reads back the coherent plan/per-endpoint receipts/gaps
// bundle for a datagram. Purged records come back with Status
// "beyond-retention" (never as an empty clean report).
func (s *Service) InvestigateDatagram(datagramID string) monitor.LookupResult {
	if s.Archive == nil {
		return monitor.LookupResult{Status: monitor.LookupNotFound, Message: "evidence archive is not configured"}
	}
	return s.Archive.Lookup(datagramID)
}

// StartInvestigation opens a durable hold on a datagram and returns its
// current evidence (or the explicit beyond-retention / not-found answer).
// The hold keeps the record eligible for read-back across retention sweeps
// until FinishInvestigation.
func (s *Service) StartInvestigation(datagramID string) (monitor.LookupResult, error) {
	if s.Archive == nil {
		return monitor.LookupResult{}, errors.New("evidence archive is not configured")
	}
	if err := s.Archive.OpenInvestigation(datagramID); err != nil {
		return monitor.LookupResult{}, err
	}
	return s.Archive.Lookup(datagramID), nil
}

// FinishInvestigation releases a datagram hold.
func (s *Service) FinishInvestigation(datagramID string) error {
	if s.Archive == nil {
		return errors.New("evidence archive is not configured")
	}
	return s.Archive.CloseInvestigation(datagramID)
}

// EndReconcileScope marks an interface/group/source reconciliation range as
// ended so its evidence becomes purge-eligible after the retention grace.
func (s *Service) EndReconcileScope(key filters.PlanKey, reason string) error {
	if s.Archive == nil {
		return errors.New("evidence archive is not configured")
	}
	return s.Archive.EndScope(key, reason)
}

// RotateEvidenceLog forces a segment rotation. An investigation in flight is
// unaffected: each conclusion stays in its own generation-bound record.
func (s *Service) RotateEvidenceLog() error {
	if s.Archive == nil {
		return errors.New("evidence archive is not configured")
	}
	return s.Archive.Rotate()
}

// ApplyRetention runs a cleanup sweep at now and returns the purge summary.
func (s *Service) ApplyRetention(now time.Time) (monitor.PurgeReport, error) {
	if s.Archive == nil {
		return monitor.PurgeReport{}, errors.New("evidence archive is not configured")
	}
	return s.Archive.Purge(now)
}
