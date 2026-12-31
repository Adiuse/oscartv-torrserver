package torrserverkit

import "time"

// The session's demandUpdateMu protects the assignment until the next
// window. The primary always keeps the HTTP read, even if the helper dies.
type forwardAssignment struct {
	primary, helper *runtimeCandidate
	split int64 // relative to demandOffset, rounded on the reference layout
}

func (s *runtimePlaybackSession) assignForward(offset, urgent, total int64) forwardAssignment {
	s.mu.RLock()
	p := s.candidates[s.primaryCandidateID]
	s.mu.RUnlock()
	fallback := forwardAssignment{primary: p, split: total}
	if p == nil || p.binding == nil || urgent <= 0 {
		return fallback
	}
	p.mu.Lock()
	live := p.desiredActive && p.file != nil
	p.mu.Unlock()

	var helper *runtimeCandidate
	for _, c := range s.candidates {
		if c == p { continue }
		c.mu.Lock()
		ready := c.desiredActive && c.file != nil && c.readyErr == nil
		c.mu.Unlock()
		if ready && (helper == nil || c.config.CandidateID < helper.config.CandidateID) {
			helper = c
		}
	}
	if !live && helper != nil {
		// During promotion exactly one surviving reader owns the request.
		return forwardAssignment{primary: helper, split: total}
	}
	if helper == nil { return fallback }
	fallback.helper = helper
	if total <= urgent { return fallback }
	p.binding.mu.RLock()
	info, start := p.binding.info, p.binding.targetStart
	p.binding.mu.RUnlock()
	if info == nil || info.PieceLength <= 0 { return fallback }
	// Bound the historical useful-byte weight so a new helper can contribute.
	share := 0.5
	s.metrics.mu.Lock()
	a, b := s.metrics.candidates[p.config.CandidateID], s.metrics.candidates[helper.config.CandidateID]
	if a != nil && b != nil && b.usefulVerifiedBytes > 0 && a.usefulVerifiedBytes > 0 {
		share = float64(a.usefulVerifiedBytes)/(float64(a.usefulVerifiedBytes)+float64(b.usefulVerifiedBytes))
		if share < 0.25 { share = 0.25 }
		if share > 0.75 { share = 0.75 }
	}
	s.metrics.mu.Unlock()
	split := urgent + int64(float64(total-urgent)*share)
	step := info.PieceLength
	if rem := (start + offset + split) % step; rem != 0 {
		if step-rem >= total-split { return fallback }
		split += step-rem
	}
	if split >= total { return fallback }
	return forwardAssignment{primary: p, helper: helper, split: split}
}

func (a forwardAssignment) window(c *runtimeCandidate, offset, current, total int64) (int64, int64, int64) {
	if a.primary == nil { return offset, current, total }
	if c == a.primary { return offset, current, a.split }
	if c == a.helper { return offset+a.split, 0, total-a.split }
	return offset, 0, 0
}

// At most one speculative duplicate, only for an HTTP read still blocked
// after two seconds. No stale callback may touch the next seek or window.
func (s *runtimePlaybackSession) armUrgentRetry(a forwardAssignment, offset, urgent int64, epoch uint64) {
	if s.urgentRetry != nil {
		s.urgentRetry.Stop()
		s.urgentRetry = nil
	}
	if a.helper == nil || urgent <= 0 || urgent > 512<<10 { return }
	if s.retryIssued && s.retryEpoch == epoch && s.retryOffset == offset { return }
	var timer *time.Timer
	timer = time.AfterFunc(2*time.Second, func() {
		s.demandUpdateMu.Lock()
		defer s.demandUpdateMu.Unlock()
		if timer != s.urgentRetry { return }
		s.urgentRetry = nil
		s.mu.RLock()
		valid := !s.closed && s.hasDemand && epoch == s.demandEpoch &&
			s.demandRequestCancel != nil && s.demandOffset == offset &&
			s.candidates[s.primaryCandidateID] == a.primary
		s.mu.RUnlock()
		if !valid || s.store.coveredLength(s.targetAssetKey, offset, offset+urgent) >= urgent { return }
		// The existing storage binding still verifies the complete reference
		// piece before any byte can become visible to the HTTP reader.
		s.retryIssued, s.retryEpoch, s.retryOffset = true, epoch, offset
		_ = a.helper.updateDemand(offset, urgent, urgent, epoch)
	})
	s.urgentRetry = timer
}

// Call only with demandUpdateMu held, outside candidate lifecycle locks.
// A helper can become ready after the last HTTP request has already blocked.
func (s *runtimePlaybackSession) rebalanceIfActive(c *runtimeCandidate) {
	c.mu.Lock()
	active := c.desiredActive && c.file != nil && c.readyErr == nil
	c.mu.Unlock()
	if active { s.rebalanceOutstanding() }
}

func (s *runtimePlaybackSession) rebalanceOutstanding() {
	s.mu.RLock()
	current := !s.closed && s.hasDemand && s.demandEpoch == s.assignedEpoch &&
		s.demandRequestCancel != nil && s.requestedDemandLength > 0
	offset, length := s.requestedDemandOffset, s.requestedDemandLength
	s.mu.RUnlock()
	if current {
		// Keep the existing HTTP generation. A supplemental failure must
		// not invalidate the primary's HTTP reader.
		_ = s.setDemandLocked(offset, length, false)
	}
}
