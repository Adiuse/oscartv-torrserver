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
