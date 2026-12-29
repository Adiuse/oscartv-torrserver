package torrserverkit

import (
	"bytes"
	"crypto/sha1"
	"errors"
)

const (
	exactV1           = "V1_EXACT_PIECES"
	partialV1         = "V1_PARTIAL_VERIFIED"
	rebuildV1         = "V1_REVERIFIED"
	maxReferencePiece = 16 << 20
)

func isV1Method(m string) bool { return m == exactV1 || m == partialV1 || m == rebuildV1 }

type pieceLayout struct {
	start, end, total, step int64
	hashes                  []byte
}

func (p pieceLayout) valid() bool {
	return p.start >= 0 && p.start < p.end && p.end <= p.total && p.step > 0 && p.step <= maxReferencePiece && len(p.hashes)%sha1.Size == 0 && int64(len(p.hashes)/sha1.Size) == 1+(p.total-1)/p.step
}
func (p pieceLayout) hash(i int64) []byte { return p.hashes[i*sha1.Size : (i+1)*sha1.Size] }

var referenceMismatch = errors.New("reference piece mismatch")

// Read from private storage into a new snapshot. Only the checked slice may
// escape. Pieces spanning another file always belong to the primary.
func (p pieceLayout) donate(method string, h pieceLayout, lo, hi int64, read func(int64, []byte) error, publish func(int64, []byte) error) error {
	if !isV1Method(method) || !p.valid() || !h.valid() || p.end-p.start != h.end-h.start || lo < 0 || hi <= lo || hi > p.end-p.start {
		return nil
	}
	aligned := p.step == h.step && p.start%p.step == h.start%h.step
	if aligned == (method == rebuildV1) {
		return nil
	}
	for i := (p.start + lo) / p.step; i <= (p.start+hi-1)/p.step; i++ {
		start := i * p.step
		size := min(p.step, p.total-start)
		off := start - p.start
		if off < 0 || size > p.end-start {
			continue
		}
		pos := h.start + off
		if aligned && (size != min(h.step, h.total-pos) || !bytes.Equal(p.hash(i), h.hash(pos/h.step))) {
			continue
		}
		buf := make([]byte, size)
		if read(pos, buf) != nil {
			continue
		}
		digest := sha1.Sum(buf)
		if !bytes.Equal(digest[:], p.hash(i)) {
			return referenceMismatch
		}
		if err := publish(off, buf); err != nil {
			return err
		}
	}
	return nil
}

// Check once per immutable metadata pair, before the first Exact donation.
// A leading/trailing piece shared with a neighbouring file is never Exact.
func (p pieceLayout) exactMatch(h pieceLayout) bool {
	if !p.valid() || !h.valid() || p.step != h.step || p.end-p.start != h.end-h.start ||
		p.start%p.step != 0 || h.start%h.step != 0 {
		return false
	}
	if p.end%p.step != 0 && (p.end != p.total || h.end != h.total) {
		return false
	}
	block := func(q pieceLayout) []byte {
		return q.hashes[q.start/q.step*sha1.Size : ((q.end-1)/q.step+1)*sha1.Size]
	}
	return bytes.Equal(block(p), block(h))
}
