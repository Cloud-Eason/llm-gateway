// Package auth implements API key authentication: key generation and validation, a two-level auth cache, and cross-instance cache invalidation.
// Design: docs/DESIGN.md §10.2, §10.3.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"math/big"
	"strings"
)

const (
	// KeyPrefix is the fixed prefix of every gateway key, so secret scanners can detect leaks.
	KeyPrefix = "sk-gw-"
	// randomLen = ⌈256 / log2(62)⌉: base62 encoding of 32 random bytes, left-padded with zeros to a fixed length.
	randomLen = 43
	// KeyLen is the length of a complete key.
	KeyLen = len(KeyPrefix) + randomLen
	// displayLen is the plaintext part stored in the database: prefix + first 8 random characters, for identification only.
	displayLen = len(KeyPrefix) + 8
)

// GeneratedKey is a newly generated key. Plaintext is returned to the creator exactly once and never stored.
type GeneratedKey struct {
	Plaintext string
	Prefix    string
	Hash      [sha256.Size]byte
}

// GenerateKey generates an sk-gw- + base62(32 bytes) key using crypto/rand.
func GenerateKey() (GeneratedKey, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return GeneratedKey{}, err
	}
	random := new(big.Int).SetBytes(b[:]).Text(62) // big.Int's base-62 alphabet is 0-9a-zA-Z
	plaintext := KeyPrefix + strings.Repeat("0", randomLen-len(random)) + random
	return GeneratedKey{
		Plaintext: plaintext,
		Prefix:    plaintext[:displayLen],
		Hash:      sha256.Sum256([]byte(plaintext)),
	}, nil
}

// ParseKey validates the key format and returns its hash. Malformed keys are rejected without touching any cache or the database.
func ParseKey(s string) ([sha256.Size]byte, bool) {
	if len(s) != KeyLen || !strings.HasPrefix(s, KeyPrefix) {
		return [sha256.Size]byte{}, false
	}
	for i := len(KeyPrefix); i < len(s); i++ {
		c := s[i]
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z') {
			return [sha256.Size]byte{}, false
		}
	}
	return sha256.Sum256([]byte(s)), true
}
