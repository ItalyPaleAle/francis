// Package legacycrypto holds the classical Ed25519 credentials that clusters used before the switch to ML-DSA-87
// It owns the Ed25519 CA derivation, Ed25519 workload keys, and the v1 bootstrap proof, so the compatibility code stays in one place
// Once every supported cluster has reached feature level 3, this package, protocol v1, and their fixtures can be deleted together
package legacycrypto

import (
	"crypto/ed25519"
	"errors"

	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/tls/ca"
)

const (
	// caHKDFInfo domain-separates the Ed25519 CA key derivation from any other use of the runtime PSK
	// It must never change: the derived root is pinned by operators and its bytes are fixed by a golden fixture
	caHKDFInfo = "francis-ca-v1"

	// caCommonName is the subject of the original Ed25519 root
	caCommonName = "Francis CA"
)

// DeriveEd25519CA derives the deterministic Ed25519 CA from a single runtime PSK
// The result is byte-identical to the CA of releases before the ML-DSA-87 switch
func DeriveEd25519CA(psk []byte) (*ca.CA, error) {
	seed, err := ca.DeriveSeed(psk, caHKDFInfo, ed25519.SeedSize)
	if err != nil {
		return nil, err
	}

	// Ed25519 signing is itself deterministic, so the key can sign the root directly
	return ca.NewDeterministicRoot(ed25519.NewKeyFromSeed(seed), caCommonName)
}

// Ed25519Bundle derives one Ed25519 CA per PSK, preserving order so index 0 is the primary
func Ed25519Bundle(psks [][]byte) ([]*ca.CA, error) {
	return ca.DeriveBundle(psks, DeriveEd25519CA)
}

// jwtChannelBindDomainV1 domain-separates the Ed25519 proof-of-possession signature that binds a v1 JWT bootstrap registration to its TLS session
const jwtChannelBindDomainV1 = "francis-bootstrap-jwt-v1"

// SignJWTChannelBindingV1 signs the TLS channel-binding value and bootstrap token with the host's Ed25519 workload key, as protocol v1 requires
func SignJWTChannelBindingV1(priv ed25519.PrivateKey, cb []byte, token string) []byte {
	return ed25519.Sign(priv, bootstrapauth.JWTChannelBindTranscript(jwtChannelBindDomainV1, cb, token))
}

// VerifyJWTChannelBindingV1 verifies a v1 proof signed by the raw Ed25519 key pub over the TLS channel binding and bootstrap token
func VerifyJWTChannelBindingV1(pub []byte, cb []byte, token string, proof []byte) bool {
	if len(pub) != ed25519.PublicKeySize || len(proof) != ed25519.SignatureSize || len(cb) == 0 {
		return false
	}

	return ed25519.Verify(ed25519.PublicKey(pub), bootstrapauth.JWTChannelBindTranscript(jwtChannelBindDomainV1, cb, token), proof)
}

// ParseWorkloadKeyV1 decodes a v1 workload key, which travels as a raw 32-byte Ed25519 public key
func ParseWorkloadKeyV1(raw []byte) (ed25519.PublicKey, error) {
	if len(raw) != ed25519.PublicKeySize {
		return nil, errors.New("invalid Ed25519 workload public key")
	}
	return ed25519.PublicKey(raw), nil
}
