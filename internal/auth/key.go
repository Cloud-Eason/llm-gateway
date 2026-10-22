// Package auth 实现 API Key 认证：key 的生成与校验、两级认证缓存、跨实例的缓存失效。
// 设计见 docs/DESIGN.md §10.2、§10.3。
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"math/big"
	"strings"
)

const (
	// KeyPrefix 是所有网关 key 的固定前缀，便于 secret scanner 识别泄漏。
	KeyPrefix = "sk-gw-"
	// randomLen = ⌈256 / log2(62)⌉：32 字节随机数的 base62 表示，左补零到固定长度。
	randomLen = 43
	// KeyLen 是完整 key 的长度。
	KeyLen = len(KeyPrefix) + randomLen
	// displayLen 是入库的明文部分：前缀 + 随机部分前 8 位，仅用于识别。
	displayLen = len(KeyPrefix) + 8
)

// GeneratedKey 是新生成的 key。Plaintext 只返回给创建者一次，不落库。
type GeneratedKey struct {
	Plaintext string
	Prefix    string
	Hash      [sha256.Size]byte
}

// GenerateKey 用 crypto/rand 生成 sk-gw- + base62(32 字节) 的 key。
func GenerateKey() (GeneratedKey, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return GeneratedKey{}, err
	}
	random := new(big.Int).SetBytes(b[:]).Text(62) // big.Int 的 62 进制字符集为 0-9a-zA-Z
	plaintext := KeyPrefix + strings.Repeat("0", randomLen-len(random)) + random
	return GeneratedKey{
		Plaintext: plaintext,
		Prefix:    plaintext[:displayLen],
		Hash:      sha256.Sum256([]byte(plaintext)),
	}, nil
}

// ParseKey 校验 key 的格式并返回其哈希。格式不对的 key 直接拒绝，不查任何缓存或数据库。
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
