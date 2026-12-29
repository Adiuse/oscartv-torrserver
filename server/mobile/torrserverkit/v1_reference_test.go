package torrserverkit

import (
	"crypto/sha1"
	"errors"
	"testing"
)

func TestReferenceGate(t *testing.T) {
	a, b := sha1.Sum([]byte("abcd")), sha1.Sum([]byte("ef"))
	p := pieceLayout{0, 6, 6, 4, append(a[:], b[:]...)}
	for _, c := range []struct {
		m          string
		h          pieceLayout
		data, want string
		bad        bool
	}{
		{exactV1, p, "abcdef", "abcdef", false},
		{partialV1, pieceLayout{0, 6, 6, 4, append(a[:], a[:]...)}, "abcdxx", "abcd", false},
		{rebuildV1, pieceLayout{1, 7, 8, 2, make([]byte, 80)}, "_abcdef", "abcdef", false},
		{rebuildV1, pieceLayout{1, 7, 8, 2, make([]byte, 80)}, "_xbcdef", "", true},
		{exactV1, p, "xbcdef", "", true},
		{exactV1, pieceLayout{}, "", "", false},
	} {
		got := ""
		err := p.donate(c.m, c.h, 0, 6, func(pos int64, b []byte) error { copy(b, c.data[pos:]); return nil }, func(_ int64, b []byte) error { got += string(b); return nil })
		if got != c.want || errors.Is(err, referenceMismatch) != c.bad {
			t.Fatal(c.m, got, err)
		}
	}
}

func TestExactCoversAllPieces(t *testing.T) {
	p := pieceLayout{0, 8, 8, 4, make([]byte, 40)}
	h := pieceLayout{4, 12, 12, 4, make([]byte, 60)}
	if !p.exactMatch(h) {
		t.Fatal("whole aligned file rejected")
	}
	h.hashes[59] = 1
	if p.exactMatch(h) {
		t.Fatal("late difference accepted")
	}
	h.hashes[59] = 0
	p.end, h.end = 7, 11
	if p.exactMatch(h) {
		t.Fatal("neighbour accepted")
	}
	p.total, h.total = 7, 11
	if !p.exactMatch(h) {
		t.Fatal("short final piece rejected")
	}
	p.start, h.start = 1, 5
	if p.exactMatch(h) {
		t.Fatal("shared first piece accepted")
	}
}
