// Package uuid generates random (version 4) UUIDs from crypto/rand.
package uuid

import (
	"crypto/rand"
	"fmt"
)

// Masks that set the RFC 9562 version (byte 6) and variant (byte 8) bits on the random bytes.
const (
	versionMask = 0x0f // keeps the low nibble of byte 6, clearing the version field
	version4    = 0x40 // version 4 (random) in the high nibble of byte 6
	variantMask = 0x3f // keeps the low 6 bits of byte 8, clearing the variant field
	variantRFC  = 0x80 // variant bits 10: the RFC 9562 layout
)

// NewV4 returns a new random version-4 UUID in lowercase 8-4-4-4-12 form, such as
// "f47ac10b-58cc-4372-a567-0e02b2c3d479". Its 122 random bits come from crypto/rand, so it is
// unguessable, and it cannot fail.
func NewV4() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // never returns an error since Go 1.24 (it crashes instead); go.mod requires 1.25
	b[6] = b[6]&versionMask | version4
	b[8] = b[8]&variantMask | variantRFC
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
