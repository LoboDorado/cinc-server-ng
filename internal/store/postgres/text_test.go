package postgres

import (
	"fmt"
	"sort"
	"strings"
	"testing"
)

// encodeText must make any Go string storable in a TEXT column (no NUL),
// decode back exactly, and keep byte-wise order, so ORDER BY over a
// COLLATE "C" column still matches sort.Strings over the original names.
// Needs no database.
func TestTextEncodingRoundTripsAndKeepsOrder(t *testing.T) {
	alphabet := []string{"\x00", "\x01", "\x02", "a", "b", "\xc3\x84"} // includes a UTF-8 'Ä'
	var all []string
	var build func(prefix string, depth int)
	build = func(prefix string, depth int) {
		all = append(all, prefix)
		if depth == 0 {
			return
		}
		for _, c := range alphabet {
			build(prefix+c, depth-1)
		}
	}
	build("", 4)

	for _, s := range all {
		enc := encodeText(s)
		if strings.IndexByte(enc, 0) >= 0 {
			t.Fatalf("encodeText(%q) = %q still holds a NUL", s, enc)
		}
		if dec := decodeText(enc); dec != s {
			t.Fatalf("decodeText(encodeText(%q)) = %q", s, dec)
		}
	}

	byOriginal := append([]string(nil), all...)
	sort.Strings(byOriginal)
	byEncoded := append([]string(nil), all...)
	sort.Slice(byEncoded, func(i, j int) bool { return encodeText(byEncoded[i]) < encodeText(byEncoded[j]) })
	if fmt.Sprintf("%q", byOriginal) != fmt.Sprintf("%q", byEncoded) {
		t.Fatal("ordering by encoded strings differs from ordering by the originals")
	}

	// Names without NUL or \x01, which is every name stored before the
	// encoding existed, must be stored exactly as before.
	for _, s := range []string{"", "nodes", "web01.example.com", "users_keys:alice", "Ähen"} {
		if enc := encodeText(s); enc != s {
			t.Fatalf("encodeText(%q) = %q, want it unchanged", s, enc)
		}
	}
}
