package protocol

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The types below are the v1 wire declarations of releases before feature levels, copied verbatim
// They check that those releases can still decode what this release sends on a v1 session, and that this release decodes what they send

type v1RegisterAuth struct {
	Method string `msgpack:"method"`
	Proof  []byte `msgpack:"proof,omitempty"`
	Token  string `msgpack:"token,omitempty"`
}

type v1RegisterHostRequest struct {
	PreviousHostID string          `msgpack:"prevHostId,omitempty"`
	Address        string          `msgpack:"address"`
	ActorTypes     []ActorHostType `msgpack:"actorTypes,omitempty"`
	Auth           v1RegisterAuth  `msgpack:"auth,omitempty"`
	WorkloadPubKey []byte          `msgpack:"wlpub,omitempty"`
}

type v1RegisterHostResponse struct {
	HostID                string   `msgpack:"hostId"`
	SessionID             string   `msgpack:"sessionId"`
	ProtocolVersion       uint16   `msgpack:"v"`
	HealthCheckDeadlineMs int64    `msgpack:"healthDeadline"`
	Reattached            bool     `msgpack:"reattached,omitempty"`
	WorkloadCertDER       []byte   `msgpack:"wlcert,omitempty"`
	CABundlePEM           [][]byte `msgpack:"cabundle,omitempty"`
	CertNotAfterMs        int64    `msgpack:"certExp,omitempty"`
	ServerProof           []byte   `msgpack:"sproof,omitempty"`
}

type v1RenewCertResponse struct {
	WorkloadCertDER []byte   `msgpack:"wlcert"`
	CABundlePEM     [][]byte `msgpack:"cabundle"`
	CertNotAfterMs  int64    `msgpack:"certExp"`
}

func TestV1WireCompatibility(t *testing.T) {
	t.Run("original runtimes decode a registration with the level field", func(t *testing.T) {
		b, err := Marshal(RegisterHostRequest{
			Address:          "10.0.0.1:1000",
			WorkloadPubKey:   []byte("key"),
			FeatureLevel:     2,
			PinnedAlgorithms: []string{"Ed25519", "ML-DSA-87"},
			Auth:             RegisterAuth{Method: "psk", Proof: []byte("p")},
		})
		require.NoError(t, err)

		var old v1RegisterHostRequest
		err = Unmarshal(b, &old)
		require.NoError(t, err)
		assert.Equal(t, "10.0.0.1:1000", old.Address)
		assert.Equal(t, []byte("key"), old.WorkloadPubKey)
		assert.Equal(t, "psk", old.Auth.Method)
	})

	t.Run("a registration from an original host has no level", func(t *testing.T) {
		b, err := Marshal(v1RegisterHostRequest{Address: "10.0.0.1:1000", WorkloadPubKey: []byte("key")})
		require.NoError(t, err)

		var cur RegisterHostRequest
		err = Unmarshal(b, &cur)
		require.NoError(t, err)
		assert.Equal(t, 0, cur.FeatureLevel)
		assert.Empty(t, cur.PinnedAlgorithms)
	})

	t.Run("original hosts decode responses with the crypto bundles and the floor", func(t *testing.T) {
		b, err := Marshal(RegisterHostResponse{
			HostID:          "h",
			SessionID:       "s",
			ProtocolVersion: ProtocolVersionV1,
			CABundlePEM:     [][]byte{[]byte("ed")},
			CryptoBundles: CryptoBundles{
				PQCABundlePEM: [][]byte{[]byte("pq")},
			},
			FeatureFloor: 2,
		})
		require.NoError(t, err)

		var old v1RegisterHostResponse
		err = Unmarshal(b, &old)
		require.NoError(t, err)
		assert.Equal(t, "h", old.HostID)
		assert.Equal(t, [][]byte{[]byte("ed")}, old.CABundlePEM)

		// The embedded fields are inlined, not nested
		var cur RegisterHostResponse
		err = Unmarshal(b, &cur)
		require.NoError(t, err)
		assert.Equal(t, 2, cur.FeatureFloor)
		assert.Equal(t, [][]byte{[]byte("pq")}, cur.PQCABundlePEM)

		var raw map[string]any
		err = Unmarshal(b, &raw)
		require.NoError(t, err)
		assert.Contains(t, raw, "floor")
		assert.Contains(t, raw, "pqcabundle")
		assert.NotContains(t, raw, "CryptoBundles")

		b, err = Marshal(RenewCertResponse{WorkloadCertDER: []byte("c"), CABundlePEM: [][]byte{[]byte("ed")}, CryptoBundles: CryptoBundles{RetireLegacy: true}, FeatureFloor: 3})
		require.NoError(t, err)
		var oldRenew v1RenewCertResponse
		err = Unmarshal(b, &oldRenew)
		require.NoError(t, err)
		assert.Equal(t, []byte("c"), oldRenew.WorkloadCertDER)
	})

	t.Run("health check responses carry the floor and original runtimes sent none", func(t *testing.T) {
		env := (&Envelope{}).Reply(KindHealthCheckResponse, nil)
		var resp HealthCheckResponse
		err := env.DecodePayload(&resp)
		require.NoError(t, err)
		assert.Equal(t, 0, resp.FeatureFloor)
	})

	t.Run("versions negotiate exactly", func(t *testing.T) {
		v, err := NegotiateVersion(ProtocolVersionV1)
		require.NoError(t, err)
		assert.Equal(t, ProtocolVersionV1, v)
		v, err = NegotiateVersion(ProtocolVersionV2)
		require.NoError(t, err)
		assert.Equal(t, ProtocolVersionV2, v)
		_, err = NegotiateVersion(ProtocolVersionV2 + 1)
		require.Error(t, err)
		_, err = NegotiateVersion(0)
		require.Error(t, err)
	})
}
