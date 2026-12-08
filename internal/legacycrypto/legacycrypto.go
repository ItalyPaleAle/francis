// Package legacycrypto implements the legacy Ed25519 CA derivation, workload key parsing, and protocol v1 JWT bootstrap proofs
// This package exists for backwards compatibility and will be removed in a future release
package legacycrypto

import (
	"crypto/ed25519"
	"errors"

	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/tls/ca"
)

const (
	// caHKDFInfo domain-separates the Ed25519 CA key derivation from other uses of the runtime PSK
	caHKDFInfo = "francis-ca-v1"

	// caCommonName is the Subject CN of the Ed25519 root certificate
	caCommonName = "Francis CA"

	// jwtChannelBindDomainV1 domain-separates the protocol v1 Ed25519 JWT bootstrap proof-of-possession signature
	jwtChannelBindDomainV1 = "francis-bootstrap-jwt-v1"
)

// DeriveEd25519CA derives the deterministic Ed25519 CA from a single runtime PSK
func DeriveEd25519CA(psk []byte) (*ca.CA, error) {
	seed, err := ca.DeriveSeed(psk, caHKDFInfo, ed25519.SeedSize)
	if err != nil {
		return nil, err
	}

	return ca.NewDeterministicRoot(ed25519.NewKeyFromSeed(seed), caCommonName)
}

// Ed25519Bundle derives one Ed25519 CA per PSK, with index 0 as the primary issuer
func Ed25519Bundle(psks [][]byte) ([]*ca.CA, error) {
	return ca.DeriveBundle(psks, DeriveEd25519CA)
}

// SignJWTChannelBindingV1 signs the TLS channel-binding value and bootstrap token with an Ed25519 workload key for protocol v1
func SignJWTChannelBindingV1(priv ed25519.PrivateKey, cb []byte, token string) []byte {
	return ed25519.Sign(priv, bootstrapauth.JWTChannelBindTranscript(jwtChannelBindDomainV1, cb, token))
}

// VerifyJWTChannelBindingV1 verifies a protocol v1 Ed25519 signature over the TLS channel binding and bootstrap token
func VerifyJWTChannelBindingV1(pub []byte, cb []byte, token string, proof []byte) bool {
	if len(pub) != ed25519.PublicKeySize || len(proof) != ed25519.SignatureSize || len(cb) == 0 {
		return false
	}

	return ed25519.Verify(ed25519.PublicKey(pub), bootstrapauth.JWTChannelBindTranscript(jwtChannelBindDomainV1, cb, token), proof)
}

// ParseWorkloadKeyV1 parses a raw 32-byte Ed25519 workload public key used by protocol v1
func ParseWorkloadKeyV1(raw []byte) (ed25519.PublicKey, error) {
	if len(raw) != ed25519.PublicKeySize {
		return nil, errors.New("invalid Ed25519 workload public key")
	}

	return ed25519.PublicKey(raw), nil
}
