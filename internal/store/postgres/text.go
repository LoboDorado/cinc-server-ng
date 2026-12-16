package postgres

import "strings"

// A Postgres TEXT value cannot contain NUL (0x00): binding one fails with
// `invalid byte sequence for encoding "UTF8": 0x00`. The store.Backend
// contract lets a name hold any byte a Go string can, and the API depends on
// that: group-membership rows are keyed group+"\x00"+kind+"\x00"+actor
// (internal/api/groupmembers.go). So every org, collection, key, and checksum
// this backend binds to a TEXT column goes through encodeText, and every one
// it reads back through decodeText.
//
// The escape uses 0x01 and is order-preserving:
//
//	0x00 -> 0x01 0x01
//	0x01 -> 0x01 0x02
//	every other byte unchanged
//
// At the first byte where two strings differ, the encodings differ in the
// same direction: 0x00 and 0x01 both become a sequence starting with 0x01
// (0x01 0x01 sorting before 0x01 0x02), and every other byte, being at least
// 0x02, sorts after either. A string that is a prefix of another encodes to a
// prefix of the other's encoding. So comparing encodings byte-wise, as
// COLLATE "C" does, orders rows exactly as sort.Strings orders the original
// names, which the conformance suite's sort-order tests require.
//
// A name with neither byte encodes to itself, so everything stored before
// this encoding existed reads back unchanged. 0x01 is ASCII, so an encoding
// is valid UTF-8 exactly when the original is.

// encodeText makes s storable in a TEXT column. See the comment above.
func encodeText(s string) string {
	if strings.IndexByte(s, 0x00) < 0 && strings.IndexByte(s, 0x01) < 0 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 4)
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case 0x00:
			b.WriteString("\x01\x01")
		case 0x01:
			b.WriteString("\x01\x02")
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// decodeText reverses encodeText. A 0x01 not followed by 0x01 or 0x02 can
// only come from a value written outside this package; it is kept as is.
func decodeText(s string) string {
	if strings.IndexByte(s, 0x01) < 0 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == 0x01 && i+1 < len(s) {
			switch s[i+1] {
			case 0x01:
				b.WriteByte(0x00)
				i++
				continue
			case 0x02:
				b.WriteByte(0x01)
				i++
				continue
			}
		}
		b.WriteByte(c)
	}
	return b.String()
}
