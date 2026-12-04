// Package hosttls builds the TLS configurations used by hosts for their runtime and peer connections
// Certificates and trust anchors are read live from a certholder, so a workload-cert renewal or a root rotation takes effect without rebuilding any tls.Config
// The key exchange groups and accepted peer credentials follow the cluster feature floor, read live from a featurelevel.Floor
package hosttls

import (
	"crypto/tls"

	"github.com/quic-go/quic-go/http3"

	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/featurelevel"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tls/certholder"
)

// minTLSVersion is the minimum TLS version for every host connection
const minTLSVersion = tls.VersionTLS13

// RuntimeClientTLSConfig builds the client TLS config for host-to-runtime connections
// It presents the host's workload certificate once one has been issued and verifies the runtime's certificate against the live trust bundle
// During the very first bootstrap there is no trust anchor yet: when the CA is not pinned the runtime certificate is accepted, since the PSK challenge-response still protects the credential and a JWT cluster is expected to pin the CA
// Verification runs in VerifyConnection, which Go also runs on resumed connections, and no client session cache is set, so connections never resume
// Callers dial through ApplyClientPolicy so the offered groups match the floor at the time of the dial
func RuntimeClientTLSConfig(holder *certholder.Holder, floor *featurelevel.Floor) *tls.Config {
	verifyRuntime := ca.VerifyConnectionSPIFFE(holder.Roots, ca.RuntimePrefix, nil)
	verify := func(cs tls.ConnectionState) error {
		// The crypto policy applies even to the unpinned first bootstrap, before any credential is sent
		err := cryptopolicy.CheckConnection(floor.Get(), cs)
		if err != nil {
			return err
		}

		// With no trust anchor yet this is a first bootstrap to an unpinned runtime, so accept the certificate
		if holder.Roots() == nil {
			return nil
		}

		return verifyRuntime(cs)
	}

	return &tls.Config{
		MinVersion:           minTLSVersion,
		NextProtos:           []string{http3.NextProtoH3},
		GetClientCertificate: holder.GetClientCertificate,
		// #nosec G402 -- VerifyConnection performs all verification against the live trust bundle
		InsecureSkipVerify: true,
		VerifyConnection:   verify,
	}
}

// PeerClientTLSConfig builds the client TLS config for host-to-host peer connections
// It presents the host's workload certificate and verifies the peer is a host signed by a current trust anchor
func PeerClientTLSConfig(holder *certholder.Holder, floor *featurelevel.Floor) *tls.Config {
	verifyPeer := ca.VerifyConnectionSPIFFE(holder.Roots, ca.HostPrefix, nil)
	return &tls.Config{
		MinVersion:           minTLSVersion,
		NextProtos:           []string{http3.NextProtoH3},
		GetClientCertificate: holder.GetClientCertificate,
		// #nosec G402 -- VerifyConnection performs all verification against the live trust bundle
		InsecureSkipVerify: true,
		VerifyConnection:   verifyWithPolicy(floor, verifyPeer),
	}
}

// PeerServerTLSConfig builds the server TLS config for the host's peer server
// It serves the host's workload certificate and requires every connecting peer to present a host certificate signed by a current trust anchor
// Session tickets are disabled so resumed TLS 1.3 connections cannot outlive a CA root rotation, and the checks run in VerifyConnection, which covers resumed connections too
func PeerServerTLSConfig(holder *certholder.Holder, floor *featurelevel.Floor) *tls.Config {
	verifyPeer := ca.VerifyConnectionSPIFFE(holder.Roots, ca.HostPrefix, nil)
	cfg := &tls.Config{
		MinVersion:             minTLSVersion,
		GetCertificate:         holder.GetCertificate,
		ClientAuth:             tls.RequireAnyClientCert,
		SessionTicketsDisabled: true,
		VerifyConnection:       verifyWithPolicy(floor, verifyPeer),
	}
	cfg.GetConfigForClient = cryptopolicy.ServerConfigForClient(cfg, floor)
	return cfg
}

// ApplyClientPolicy returns a copy of a client config restricted to the groups the floor allows, for use at dial time
func ApplyClientPolicy(cfg *tls.Config, floor *featurelevel.Floor) *tls.Config {
	return cryptopolicy.ApplyClient(cfg, floor.Get())
}

// verifyWithPolicy checks the crypto policy of the floor before the peer's identity
func verifyWithPolicy(floor *featurelevel.Floor, verifyPeer func(tls.ConnectionState) error) func(tls.ConnectionState) error {
	return func(cs tls.ConnectionState) error {
		err := cryptopolicy.CheckConnection(floor.Get(), cs)
		if err != nil {
			return err
		}
		return verifyPeer(cs)
	}
}
