package runtime

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/protocol"
)

func TestHostConnActorTypesConcurrent(t *testing.T) {
	c := &hostConn{hostID: "h1", sessionID: "s1"}
	c.setActorTypes([]protocol.ActorHostType{{ActorType: "T", MaxAttempts: 1}})

	const iterations = 2000
	wg := sync.WaitGroup{}

	// Writers replace the whole slice, mirroring repeated health checks carrying actor types
	for w := range 4 {
		wg.Go(func() {
			for range iterations {
				c.setActorTypes([]protocol.ActorHostType{
					{ActorType: "T", MaxAttempts: w + 1},
				})
			}
		})
	}

	// Readers range over the current snapshot concurrently with the writers
	for range 4 {
		wg.Go(func() {
			for range iterations {
				_, _ = c.actorTypeConfig("T")
			}
		})
	}

	wg.Wait()

	// The actor type is still resolvable after the concurrent churn
	at, ok := c.actorTypeConfig("T")
	assert.True(t, ok)
	assert.Equal(t, "T", at.ActorType)
}

// TestHostConnActorTypeConfigUnset returns not-found when no actor types have been advertised yet
func TestHostConnActorTypeConfigUnset(t *testing.T) {
	c := &hostConn{hostID: "h1", sessionID: "s1"}

	_, ok := c.actorTypeConfig("T")
	assert.False(t, ok)
}

func TestHostConnUsesLegacyCredentials(t *testing.T) {
	tests := []struct {
		name    string
		version uint16
		alg     ca.Algorithm
		legacy  bool
	}{
		{name: "v1 session with an Ed25519 client certificate", version: protocol.ProtocolVersionV1, alg: ca.AlgorithmEd25519, legacy: true},
		{name: "v1 bootstrap without a client certificate", version: protocol.ProtocolVersionV1, alg: "", legacy: true},
		{name: "v2 session with an ML-DSA-87 client certificate", version: protocol.ProtocolVersionV2, alg: ca.AlgorithmMLDSA87, legacy: false},
		{name: "v2 bootstrap without a client certificate", version: protocol.ProtocolVersionV2, alg: "", legacy: false},
		{name: "v2 session with an Ed25519 client certificate", version: protocol.ProtocolVersionV2, alg: ca.AlgorithmEd25519, legacy: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &hostConn{hostID: "h1", sessionID: "s1", protocolVersion: tc.version, peerAlgorithm: tc.alg}
			assert.Equal(t, tc.legacy, c.usesLegacyCredentials())
		})
	}
}
