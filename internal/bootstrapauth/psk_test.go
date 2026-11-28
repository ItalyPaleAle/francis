package bootstrapauth

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPSKChallengeResponse(t *testing.T) {
	hostPSK := []byte("host-psk-0123456789abcdefghijklmn")
	p, err := NewPSK(hostPSK)
	require.NoError(t, err)

	cb := []byte("channel-binding-value-0123456789")
	cn, err := Nonce()
	require.NoError(t, err)
	sn, err := Nonce()
	require.NoError(t, err)

	clientProof := p.ClientProof(cb, cn, sn)
	serverProof := p.ServerProof(cb, cn, sn)

	// Both proofs verify against the matching channel binding and nonces
	assert.True(t, p.VerifyClientProof(cb, cn, sn, clientProof))
	assert.True(t, p.VerifyServerProof(cb, cn, sn, serverProof))

	// A tampered channel binding must fail, which is what defeats a MITM that terminates TLS
	badCB := []byte("a-different-channel-binding-val1")
	assert.False(t, p.VerifyClientProof(badCB, cn, sn, clientProof))

	// The client and server proofs must not be interchangeable, which is what defeats a reflection attack
	assert.False(t, p.VerifyServerProof(cb, cn, sn, clientProof))
	assert.False(t, p.VerifyClientProof(cb, cn, sn, serverProof))

	// A different host PSK must not verify
	other, err := NewPSK([]byte("other-psk-0123456789abcdefghijklm"))
	require.NoError(t, err)
	assert.False(t, other.VerifyClientProof(cb, cn, sn, clientProof))
}

func TestNewPSKTooShort(t *testing.T) {
	_, err := NewPSK([]byte("short"))
	require.Error(t, err)

	// 31 bytes is one byte below minPSKLen
	_, err = NewPSK([]byte("0123456789abcdef0123456789abcde"))
	require.Error(t, err)
}
