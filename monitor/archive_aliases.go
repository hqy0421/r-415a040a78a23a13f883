package monitor

import (
	"time"

	"groupferry/filters"
)

// This file provides vocabulary aliases for the retention archive so callers
// and tests can use either the investigation vocabulary (Investigate/Lookup)
// or the retention vocabulary (Query/Prune/Expire). All aliases delegate to the
// same implementation and share the same semantics.

// ErrRetentionExpired is an alias for ErrBeyondRetention.
var ErrRetentionExpired = ErrBeyondRetention

// Retention-expired status aliases.
const (
	StatusExpired          = LookupBeyondRetention
	RetentionStatusKept    = LookupRetained
	RetentionStatusExpired = LookupBeyondRetention
	RetentionStatusMissing = LookupNotFound
)

// NewRetentionStore is a policy-first constructor alias for NewRetentionLog.
func NewRetentionStore(dir string, policy RetentionPolicy) (*Archive, error) {
	return NewArchive(dir, WithRetention(policy))
}

// Query is an alias for Investigate: read back the coherent evidence bundle.
func (a *Archive) Query(datagramID string) (*Evidence, error) { return a.Investigate(datagramID) }

// GetEvidence is an alias for Investigate.
func (a *Archive) GetEvidence(datagramID string) (*Evidence, error) { return a.Investigate(datagramID) }

// ReadBack is an alias for Investigate.
func (a *Archive) ReadBack(datagramID string) (*Evidence, error) { return a.Investigate(datagramID) }

// Load re-runs recovery (alias of Recover), matching the Load convention of
// the other persisted stores in this module.
func (a *Archive) Load() (*RecoveryReport, error) { return a.Recover() }

// Prune is an alias for Purge.
func (a *Archive) Prune(now time.Time) (PurgeReport, error) { return a.Purge(now) }

// Expire is an alias for Purge.
func (a *Archive) Expire(now time.Time) (PurgeReport, error) { return a.Purge(now) }

// DeleteExpired is an alias for Purge.
func (a *Archive) DeleteExpired(now time.Time) (PurgeReport, error) { return a.Purge(now) }

// GarbageCollect is an alias for Purge.
func (a *Archive) GarbageCollect(now time.Time) (PurgeReport, error) { return a.Purge(now) }

// MarkScopeEnded marks a reconciliation range ended with a default reason.
func (a *Archive) MarkScopeEnded(key filters.PlanKey) error {
	return a.EndScope(key, "scope ended")
}

// FinishScope is an alias for CloseScope.
func (a *Archive) FinishScope(key filters.PlanKey) error { return a.CloseScope(key) }

// Protect places an investigation hold on a datagram (alias of Hold).
func (a *Archive) Protect(datagramID string) error { return a.Hold(datagramID) }

// Unprotect releases an investigation hold (alias of CloseInvestigation).
func (a *Archive) Unprotect(datagramID string) error { return a.CloseInvestigation(datagramID) }
