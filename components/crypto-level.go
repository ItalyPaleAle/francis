package components

import (
	"fmt"
)

// CryptoLevel describes which cluster credentials a member trusts and presents
// The cluster records the lowest level among its live members as a floor that only rises, and the floor decides which credentials every member uses
type CryptoLevel int

const (
	// CryptoLevelUnknown is the zero value, which providers treat as CryptoLevelLegacy
	CryptoLevelUnknown CryptoLevel = 0
	// CryptoLevelLegacy presents and trusts Ed25519 only
	// Releases without crypto levels, members with forceLegacyCrypto set, and remote hosts without an ML-DSA-87 pin are at this level
	CryptoLevelLegacy CryptoLevel = 1
	// CryptoLevelTrustPQ trusts the ML-DSA-87 roots and still presents Ed25519
	CryptoLevelTrustPQ CryptoLevel = 2
	// CryptoLevelPQ presents ML-DSA-87 on every credential
	CryptoLevelPQ CryptoLevel = 3
)

// MaxCryptoLevel is the highest crypto level this release supports
const MaxCryptoLevel = CryptoLevelPQ

// Normalize maps the zero value to CryptoLevelLegacy and clamps the level to the supported range
func (l CryptoLevel) Normalize() CryptoLevel {
	switch {
	case l <= CryptoLevelUnknown:
		return CryptoLevelLegacy
	case l > MaxCryptoLevel:
		return MaxCryptoLevel
	default:
		return l
	}
}

// Valid reports whether the level is one of the defined levels, excluding the zero value
func (l CryptoLevel) Valid() bool {
	return l >= CryptoLevelLegacy && l <= MaxCryptoLevel
}

// String implements fmt.Stringer
func (l CryptoLevel) String() string {
	switch l {
	case CryptoLevelUnknown:
		return "unknown"
	case CryptoLevelLegacy:
		return "1 (Ed25519)"
	case CryptoLevelTrustPQ:
		return "2 (trusts ML-DSA-87)"
	case CryptoLevelPQ:
		return "3 (ML-DSA-87)"
	default:
		return fmt.Sprintf("%d (invalid)", int(l))
	}
}
