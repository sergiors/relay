package redis

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

const opaqueTokenBytes = 16

// NewOpaqueToken returns a fresh cryptographically random hex token for the
// named purpose. Group-fencing generations and invocation claim tokens are both
// opaque identities, so the generator lives once here rather than being copied
// into each adapter.
func NewOpaqueToken(purpose string) (string, error) {
	var b [opaqueTokenBytes]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate %s token: %w", purpose, err)
	}
	return hex.EncodeToString(b[:]), nil
}
