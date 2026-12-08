package runtime

import (
	"context"
	"crypto"
	"crypto/tls"
	"errors"
	"log/slog"
	"slices"
	"time"
	"uuid"

	"github.com/quic-go/webtransport-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/channelbind"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/peer"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tracing"
	"github.com/italypaleale/francis/internal/wireconv"
	"github.com/italypaleale/francis/internal/wt"
	"github.com/italypaleale/francis/protocol"
)

// lookupCacheMaxTTL caps how long a placement lookup is cached at the runtime
const lookupCacheMaxTTL = 5 * time.Second

// registrationReadTimeout bounds accepting and reading the registration handshake more tightly than a regular request
const registrationReadTimeout = 10 * time.Second

// registrationErrorAckTimeout bounds how long the runtime waits for a rejected host to read its registration error before closing the session
const registrationErrorAckTimeout = 2 * time.Second

// cachedPlacement is a placement lookup result held in the runtime placement cache
type cachedPlacement struct {
	HostID        string
	Address       string
	IdleTimeoutMs int64
}

func (rt *Runtime) registrationTimeoutDuration() time.Duration {
	if rt.registrationTimeout > 0 {
		return rt.registrationTimeout
	}

	return registrationReadTimeout
}

// handleRegistration performs the registration handshake on the first stream of a session
// It returns true if the host was successfully registered
func (rt *Runtime) handleRegistration(ctx context.Context, c *hostConn) bool {
	regTimeout := rt.registrationTimeoutDuration()
	acceptCtx, acceptCancel := context.WithTimeout(ctx, regTimeout)
	stream, err := c.session.AcceptStream(acceptCtx)
	acceptCancel()
	if err != nil {
		return false
	}
	defer wt.CloseStream(stream)

	// Compute the channel binding once, used to verify a PSK challenge-response is bound to this exact TLS session
	cb, err := channelbind.Export(c.session)
	if err != nil {
		rt.log.WarnContext(ctx, "Failed to compute channel binding for registration", slog.Any("error", err))
		return false
	}

	req, err := protocol.ReadMessageWithTimeout(stream, regTimeout, protocol.MaxHandshakeMessageSize)
	if err != nil {
		return false
	}

	// Check the protocol version the host requested on the first frame, before any bootstrap processing or provider write
	version, perr := rt.acceptProtocolVersion(req.ProtocolVersion)
	if perr != nil {
		writeRegistrationError(ctx, stream, req.ErrorReply(perr))
		return false
	}

	// A host either opens with a PSK challenge, or registers directly for JWT bootstrap or an mTLS reconnect
	var pskServerProof []byte
	switch req.Kind {
	case protocol.KindRegisterHostAuth:
		regReq, serverProof, ok := rt.handleAuthBegin(ctx, stream, c, cb, req, version)
		if !ok {
			return false
		}
		req = regReq
		pskServerProof = serverProof
	case protocol.KindRegisterHost:
		// No challenge round-trip is needed for these paths
	default:
		writeRegistrationError(ctx, stream, req.ErrorReply(
			protocol.NewError(protocol.ErrCodeBadRequest, "expected host registration as the first message"),
		))
		return false
	}

	resp := rt.handleRegister(ctx, c, req, version, cb, pskServerProof)
	if resp.Kind == protocol.KindError {
		writeRegistrationError(ctx, stream, resp)
		return false
	}

	_ = protocol.WriteMessage(stream, resp)
	return true
}

// acceptProtocolVersion validates the requested protocol version against the supported versions and current feature floor
func (rt *Runtime) acceptProtocolVersion(requested uint16) (uint16, *protocol.Error) {
	version, err := protocol.NegotiateVersion(requested)
	if err != nil {
		return 0, protocol.NewError(protocol.ErrCodeProtocolVersion, err.Error())
	}

	if version < protocol.ProtocolVersionV2 && rt.floor.Get() >= featurelevels.PQ() {
		return 0, protocol.NewError(protocol.ErrCodeProtocolVersion, "this cluster has retired Ed25519 credentials and requires protocol version 2 (upgrade Francis and pin the ML-DSA-87 root)")
	}
	return version, nil
}

// writeRegistrationError sends a structured registration rejection and waits briefly for the host to close its side of the stream before the caller closes the session
// Writing the reply only hands it to the QUIC stack, which discards unread stream data if the session closes first
func writeRegistrationError(ctx context.Context, stream *webtransport.Stream, resp *protocol.Envelope) {
	_ = stream.SetWriteDeadline(time.Now().Add(registrationErrorAckTimeout))
	err := protocol.WriteMessage(stream, resp)
	if err != nil {
		return
	}

	// End our write half right after the error, then wait for the host to finish reading and close its side
	_ = stream.Close()
	stop := context.AfterFunc(ctx, func() {
		stream.CancelRead(0)
	})
	defer stop()

	_ = stream.SetReadDeadline(time.Now().Add(registrationErrorAckTimeout))
	var b [1]byte
	_, _ = stream.Read(b[:])
}

// handleAuthBegin runs the runtime side of the PSK challenge-response and returns the follow-up registration envelope and server proof on success
// The host proves knowledge of the PSK first, so an unauthenticated caller never obtains an offline brute-force target from the challenge
func (rt *Runtime) handleAuthBegin(ctx context.Context, stream *webtransport.Stream, _ *hostConn, cb []byte, req *protocol.Envelope, version uint16) (*protocol.Envelope, []byte, bool) {
	// A PSK challenge is only valid when the cluster is configured for PSK bootstrap
	if rt.bootstrapMethod != bootstrapauth.MethodPSK {
		writeRegistrationError(ctx, stream, req.ErrorReply(protocol.NewError(protocol.ErrCodeUnauthorized, "PSK bootstrap is not enabled")))
		return nil, nil, false
	}

	var begin protocol.RegisterAuthBeginRequest
	err := req.DecodePayload(&begin)
	if err != nil || begin.Method != bootstrapauth.MethodPSK || len(begin.ClientNonce) != bootstrapauth.NonceSize {
		writeRegistrationError(ctx, stream, req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "invalid PSK bootstrap request")))
		return nil, nil, false
	}

	// Generate the server nonce for the challenge without revealing a server proof yet
	serverNonce, err := bootstrapauth.Nonce()
	if err != nil {
		writeRegistrationError(ctx, stream, req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to generate nonce")))
		return nil, nil, false
	}

	challenge, err := req.ReplyWith(protocol.KindRegisterHostAuthChallenge, protocol.RegisterAuthChallengeResponse{
		ServerNonce: serverNonce,
	})
	if err != nil {
		writeRegistrationError(ctx, stream, req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to encode challenge")))
		return nil, nil, false
	}

	regTimeout := rt.registrationTimeoutDuration()
	_ = stream.SetWriteDeadline(time.Now().Add(regTimeout))
	err = protocol.WriteMessage(stream, challenge)
	if err != nil {
		return nil, nil, false
	}

	_ = stream.SetWriteDeadline(time.Time{})

	// Read the follow-up registration carrying the host's proof
	regReq, err := protocol.ReadMessageWithTimeout(stream, regTimeout, protocol.MaxHandshakeMessageSize)
	if err != nil {
		return nil, nil, false
	}
	if regReq.Kind != protocol.KindRegisterHost {
		writeRegistrationError(ctx, stream, regReq.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "expected host registration after the challenge")))
		return nil, nil, false
	}

	// The registration must run at the version the challenge was requested at
	if regReq.ProtocolVersion != version {
		writeRegistrationError(ctx, stream, regReq.ErrorReply(protocol.NewError(protocol.ErrCodeProtocolVersion, "the registration must use the protocol version of the PSK challenge")))
		return nil, nil, false
	}

	var payload protocol.RegisterHostRequest
	err = regReq.DecodePayload(&payload)
	if err != nil {
		writeRegistrationError(ctx, stream, regReq.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode registration request")))
		return nil, nil, false
	}

	// Verify the host proof over the same channel binding and nonces before computing the server proof
	ok := payload.Auth.Method == bootstrapauth.MethodPSK && rt.bootstrapPSK.VerifyClientProof(cb, begin.ClientNonce, serverNonce, payload.Auth.Proof)
	if !ok {
		writeRegistrationError(ctx, stream, regReq.ErrorReply(protocol.NewError(protocol.ErrCodeUnauthorized, "PSK authentication failed")))
		return nil, nil, false
	}

	serverProof := rt.bootstrapPSK.ServerProof(cb, begin.ClientNonce, serverNonce)
	return regReq, serverProof, true
}

// dispatch routes a request to its handler and returns the response envelope
func (rt *Runtime) dispatch(ctx context.Context, c *hostConn, req *protocol.Envelope) *protocol.Envelope {
	// Reject stale or malformed sessions: every post-registration request must carry the session ID and host ID we assigned, and the session must still be active in HostManager
	if req.SessionID == "" || req.SessionID != c.sessionID {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeSessionSuperseded, "session has been superseded"))
	}
	if req.HostID == "" || req.HostID != c.hostID {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeHostMismatch, "request is for a different host"))
	}

	cur, hasCur := rt.hosts.Get(c.hostID)
	if (c.registered.Load() && (!hasCur || cur != c)) || (hasCur && cur != c) {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeSessionSuperseded, "session has been superseded"))
	}

	// Span each request as a server span that continues the host's distributed trace
	ctx, span := tracing.Start(ctx, "runtime."+req.Kind,
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(tracing.RPCKind(req.Kind), tracing.HostID(c.hostID)),
	)
	defer span.End()

	// Time the handler so the duration can be recorded as a metric tagged by kind
	start := rt.clock.Now()
	resp := rt.route(ctx, c, req)

	// Record request count and duration, tagged by message kind
	kindAttr := metric.WithAttributes(attribute.String("kind", req.Kind))
	rt.metrics.rpcRequests.Add(ctx, 1, kindAttr)
	rt.metrics.rpcDuration.Record(ctx, rt.clock.Now().Sub(start).Seconds(), kindAttr)

	// Surface a structured error response in the span status
	if resp != nil && resp.Kind == protocol.KindError {
		tracing.Fail(ctx, "runtime returned an error for "+req.Kind)
	}
	return resp
}

// route dispatches a validated request to the handler for its kind
func (rt *Runtime) route(ctx context.Context, c *hostConn, req *protocol.Envelope) *protocol.Envelope {
	switch req.Kind {
	case protocol.KindRenewCert:
		return rt.handleRenewCert(ctx, c, req)
	case protocol.KindStartDrain:
		return rt.handleStartDrain(ctx, c, req)
	case protocol.KindUnregisterHost:
		return rt.handleUnregister(ctx, c, req)
	case protocol.KindHealthCheck:
		return rt.handleHealthCheck(ctx, c, req)
	case protocol.KindLookupActor:
		return rt.handleLookupActor(ctx, c, req)
	case protocol.KindRemoveActor:
		return rt.handleRemoveActor(ctx, c, req)
	case protocol.KindGetAlarm:
		return rt.handleGetAlarm(ctx, c, req)
	case protocol.KindSetAlarm:
		return rt.handleSetAlarm(ctx, c, req)
	case protocol.KindDeleteAlarm:
		return rt.handleDeleteAlarm(ctx, c, req)
	case protocol.KindDispatchJob:
		return rt.handleDispatchJob(ctx, c, req)
	case protocol.KindGetJob:
		return rt.handleGetJob(ctx, c, req)
	case protocol.KindListJobs:
		return rt.handleListJobs(ctx, c, req)
	case protocol.KindRetryJob:
		return rt.handleRetryJob(ctx, c, req)
	case protocol.KindDeleteJob:
		return rt.handleDeleteJob(ctx, c, req)
	case protocol.KindGetState:
		return rt.handleGetState(ctx, c, req)
	case protocol.KindSetState:
		return rt.handleSetState(ctx, c, req)
	case protocol.KindDeleteState:
		return rt.handleDeleteState(ctx, c, req)
	case protocol.KindListStates:
		return rt.handleListStates(ctx, c, req)
	default:
		return req.ErrorReply(protocol.NewErrorf(protocol.ErrCodeBadRequest, "unknown message kind %q", req.Kind))
	}
}

// handleRegister authenticates, registers or reattaches a host with the provider, tracks its session, and issues a workload certificate when needed
// cb is the TLS session's channel-binding material, and pskServerProof is non-empty when a PSK challenge-response already authenticated the session on this stream
func (rt *Runtime) handleRegister(ctx context.Context, c *hostConn, req *protocol.Envelope, version uint16, cb []byte, pskServerProof []byte) *protocol.Envelope {
	var payload protocol.RegisterHostRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode registration request"))
	}

	// The version was accepted on the first frame of the stream, and every frame must carry it
	if req.ProtocolVersion != version {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeProtocolVersion, "the registration must use the protocol version of the first frame"))
	}

	err = peer.ValidateRegistrationAddress(payload.Address, len(payload.ActorTypes) > 0)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	// Authenticate the host and require a fresh workload certificate for every bootstrap
	// A PSK challenge already authenticated the session, while JWT and mTLS reconnect are authenticated here
	var (
		joinToken          string
		joinTokenExpiresAt time.Time
		reattachID         string
	)
	preAuthed := len(pskServerProof) > 0
	issueCert := preAuthed
	if !preAuthed {
		switch payload.Auth.Method {
		case bootstrapauth.MethodJWT:
			if !verifyJWTProof(version, payload.WorkloadPubKey, cb, payload.Auth.Token, payload.Auth.Proof) {
				rt.log.WarnContext(ctx, "JWT channel-binding proof failed")
				return req.ErrorReply(protocol.NewError(protocol.ErrCodeUnauthorized, "JWT authentication failed"))
			}

			joinToken, joinTokenExpiresAt, err = rt.authenticateJWT(ctx, payload.Auth.Token)
			if err != nil {
				return req.ErrorReply(protocol.NewError(protocol.ErrCodeUnauthorized, err.Error()))
			}
			issueCert = true
		case "":
			// An mTLS reconnect carries no bootstrap credential and is identified by its client certificate
			hostID, err := rt.verifyHostClientCert(c)
			if err != nil {
				rt.log.WarnContext(ctx, "Client certificate authentication failed", slog.Any("error", err))
				return req.ErrorReply(protocol.NewError(protocol.ErrCodeUnauthorized, "client certificate authentication failed"))
			}
			reattachID = hostID
		default:
			return req.ErrorReply(protocol.NewError(protocol.ErrCodeUnauthorized, "unsupported bootstrap method"))
		}
	}

	// Resolve the identity to reattach to
	// Only an mTLS reconnect may reattach, because its identity is proven by the client certificate
	existingID := ""
	if reattachID != "" {
		// The certificate proves who we are, so any claimed PreviousHostID must match it
		if payload.PreviousHostID != "" && payload.PreviousHostID != reattachID {
			return req.ErrorReply(protocol.NewError(protocol.ErrCodeUnauthorized, "previous host ID does not match the certificate identity"))
		}
		existingID = reattachID
	}

	// Require the client certificate algorithm to match the protocol version on mTLS reconnects (Ed25519 for v1, ML-DSA-87 for v2)
	var tlsState tls.ConnectionState
	if c.session != nil {
		tlsState = c.session.SessionState().ConnectionState.TLS
	}
	peerAlg, _ := cryptopolicy.PeerAlgorithm(tlsState)
	if reattachID != "" && (peerAlg == ca.AlgorithmMLDSA87) != (version >= protocol.ProtocolVersionV2) {
		return req.ErrorReply(protocol.NewErrorf(protocol.ErrCodeProtocolVersion, "a %s client certificate cannot be used with protocol version %d", peerAlg, version))
	}

	// Parse and validate the workload public key before writing to the provider
	var workloadKey crypto.PublicKey
	switch {
	case len(payload.WorkloadPubKey) > 0:
		workloadKey, err = parseWorkloadKey(version, payload.WorkloadPubKey)
		if err != nil {
			return req.ErrorReply(protocol.NewErrorf(protocol.ErrCodeBadRequest, "invalid workload public key: %v", err))
		}
	case issueCert:
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "registration is missing the workload public key"))
	}

	// Serialize concurrent reattaches for the same host ID so the provider registration and HostManager entry commit in the same order
	if existingID != "" {
		unlockReg := rt.hosts.LockRegistration(existingID)
		defer unlockReg()
	}

	// Mint the session ID up front so the provider records this session as the owner of the registration
	sessionID := uuid.NewV4().String()

	// Register the host with the provider, reattaching to an existing registration when an identity is supplied
	regCtx, cancel := context.WithTimeout(ctx, rt.providerRequestTimeout)
	defer cancel()
	hostLevel := hostFeatureLevel(payload.FeatureLevel, version)
	res, err := rt.provider.RegisterHost(regCtx, components.RegisterHostReq{
		Address:            payload.Address,
		ActorTypes:         protocolActorTypesToComponents(payload.ActorTypes),
		ExistingHostID:     existingID,
		SessionID:          sessionID,
		RuntimeID:          rt.runtimeID,
		JoinToken:          joinToken,
		JoinTokenExpiresAt: joinTokenExpiresAt,
		FeatureLevel:       hostLevel,
	})
	switch {
	case errors.Is(err, components.ErrFeatureLevelBelowFloor):
		rt.log.WarnContext(ctx, "Rejected host registration below the cluster feature floor",
			slog.String("address", payload.Address),
			slog.Int("level", int(hostLevel)),
			slog.Int("floor", int(rt.floor.Get())),
		)
		return req.ErrorReply(protocol.NewErrorf(protocol.ErrCodeFeatureLevel, "host feature level %d is below the cluster feature floor: %s", hostLevel, belowFloorHint(hostLevel)))
	case errors.Is(err, components.ErrJoinTokenAlreadyConsumed):
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeUnauthorized, "join token has already been used"))
	case errors.Is(err, components.ErrClusterLocked):
		// An exclusive-access lease, such as the one a restore holds, keeps every host out until it's released
		// That's expected, and the host reports it, so it's only worth a debug log here as each host keeps retrying
		rt.log.DebugContext(ctx, "Rejected host registration because the cluster is locked for exclusive access", slog.String("address", payload.Address))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeClusterLocked, components.ErrClusterLocked.Error()))
	case err != nil:
		rt.log.ErrorContext(ctx, "Failed to register host", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to register host"))
	}

	// Follow the floor the provider reported, which may have just been raised
	rt.observeFeatureFloor(res.FeatureFloor)

	// An mTLS reconnect needs a replacement certificate only when the provider assigned a new identity
	if reattachID != "" && !res.Reattached {
		issueCert = true
	}

	// Build the response and mint any required workload certificate before adding c to HostManager
	healthCheckPolicy := rt.provider.HealthCheckPolicy()
	floor := rt.floor.Get()
	bundle, extra := rt.bundles(version, floor)
	resp := protocol.RegisterHostResponse{
		HostID:                res.HostID,
		SessionID:             sessionID,
		ProtocolVersion:       version,
		HealthCheckDeadlineMs: healthCheckPolicy.Deadline().Milliseconds(),
		Reattached:            res.Reattached,
		CABundlePEM:           bundle,
		ServerProof:           pskServerProof,
		CryptoBundles:         extra,
		FeatureFloor:          int(floor),
	}

	if issueCert {
		if workloadKey == nil {
			return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "registration is missing the workload public key"))
		}
		der, notAfter, certErr := rt.issueWorkloadCert(res.HostID, workloadKey)
		if certErr != nil {
			rt.log.ErrorContext(ctx, "Failed to issue workload certificate", slog.Any("error", certErr))
			return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to issue workload certificate"))
		}
		resp.WorkloadCertDER = der
		resp.CertNotAfterMs = notAfter.UnixMilli()
	}

	out, err := req.ReplyWith(protocol.KindRegisterHostResponse, resp)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to encode registration response"))
	}

	// Record the host identity and session on the connection and publish it into HostManager
	c.hostID = res.HostID
	c.sessionID = sessionID
	c.address = payload.Address
	c.setActorTypes(payload.ActorTypes)
	c.protocolVersion = version
	c.peerAlgorithm = peerAlg
	c.tlsGroup = tlsState.CurveID
	c.pinnedAlgorithms = payload.PinnedAlgorithms
	c.setFeatureLevel(hostLevel)
	rt.metrics.recordHostSession(ctx, tlsState.CurveID, peerAlg, version)

	// Warn if the host still pins an Ed25519 root after the cluster has retired Ed25519
	if rt.floor.Get() >= featurelevels.PQ() && slices.Contains(payload.PinnedAlgorithms, string(ca.AlgorithmEd25519)) {
		rt.log.WarnContext(ctx, "Host still pins an Ed25519 root after the cluster retired Ed25519 - remove the Ed25519 pin from its configuration", slog.String("hostId", res.HostID))
	}

	superseded := rt.hosts.Register(c)
	if superseded != nil {
		rt.log.InfoContext(ctx, "Superseding host session",
			slog.String("hostId", c.hostID),
			slog.String("oldSessionId", superseded.sessionID),
			slog.String("newSessionId", c.sessionID),
		)
		superseded.close(sessionErrorSuperseded, "session superseded by a newer connection")
	} else {
		// Only a genuinely new host changes the connected-hosts gauge, since supersession replaces a session in place
		rt.metrics.hostsConnected.Add(ctx, 1)
	}

	return out
}

// authenticateJWT validates a host bootstrap token, enforcing that the cluster is configured for JWT bootstrap
// Returns the join token and its expiry when the token carries a jti and an expiry
func (rt *Runtime) authenticateJWT(ctx context.Context, token string) (joinToken string, expiresAt time.Time, err error) {
	if rt.bootstrapMethod != bootstrapauth.MethodJWT {
		return "", time.Time{}, errors.New("JWT bootstrap is not enabled")
	}
	if rt.bootstrapJWT == nil {
		return "", time.Time{}, errors.New("JWT validator is not ready")
	}

	// Log the real reason server-side but return a generic error to avoid leaking validation details to the caller
	subject, jt, jtExp, err := rt.bootstrapJWT.Validate(token)
	if err != nil {
		rt.log.WarnContext(ctx, "JWT validation failed", slog.Any("error", err))
		return "", time.Time{}, errors.New("JWT authentication failed")
	}
	rt.log.DebugContext(ctx, "Host authenticated via JWT", slog.String("subject", subject))

	return jt, jtExp, nil
}

// handleRenewCert issues a fresh workload certificate over an already authenticated session
// Requests must match the session's protocol version, except for a v1-to-v2 conversion renewal once the cluster floor reaches the TrustPQ level
func (rt *Runtime) handleRenewCert(_ context.Context, c *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.RenewCertRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode renew cert request"))
	}
	if len(payload.WorkloadPubKey) == 0 {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "renew cert is missing the workload public key"))
	}

	// Bind the renewal to the session's version, allowing only the conversion from v1 to v2 once the cluster has started switching
	version := c.protocolVersion
	if req.ProtocolVersion != c.protocolVersion {
		conversion := c.protocolVersion == protocol.ProtocolVersionV1 &&
			req.ProtocolVersion == protocol.ProtocolVersionV2 &&
			rt.floor.Get() >= featurelevels.TrustPQ()
		if !conversion {
			return req.ErrorReply(protocol.NewErrorf(protocol.ErrCodeProtocolVersion, "a renewal on a protocol version %d session can't use version %d", c.protocolVersion, req.ProtocolVersion))
		}
		version = protocol.ProtocolVersionV2
	}

	pub, err := parseWorkloadKey(version, payload.WorkloadPubKey)
	if err != nil {
		return req.ErrorReply(protocol.NewErrorf(protocol.ErrCodeBadRequest, "invalid workload public key: %v", err))
	}

	// dispatch already verified the session and host ID, so the certificate is issued for this connection's host
	der, notAfter, err := rt.issueWorkloadCert(c.hostID, pub)
	if err != nil {
		rt.log.Error("Failed to renew workload certificate", slog.String("hostId", c.hostID), slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to issue certificate"))
	}
	if version != c.protocolVersion {
		rt.log.Info("Issued an ML-DSA-87 certificate to a converting host", slog.String("hostId", c.hostID))
	}

	floor := rt.floor.Get()
	bundle, extra := rt.bundles(version, floor)
	return rt.reply(req, protocol.KindRenewCertResponse, protocol.RenewCertResponse{
		WorkloadCertDER: der,
		CABundlePEM:     bundle,
		CertNotAfterMs:  notAfter.UnixMilli(),
		CryptoBundles:   extra,
		FeatureFloor:    int(floor),
	})
}

// handleStartDrain marks a host draining before it begins halting its local actors, while keeping its existing placements intact
func (rt *Runtime) handleStartDrain(parentCtx context.Context, c *hostConn, req *protocol.Envelope) *protocol.Envelope {
	// Mark the host draining locally and persist the draining flag conditionally on c.sessionID so a superseded session on an old replica cannot poison a newer session's registration
	c.setDraining()

	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	_, err := rt.provider.UpdateActorHost(ctx, c.hostID, components.UpdateActorHostReq{
		Draining:  true,
		SessionID: c.sessionID,
	})
	switch {
	case errors.Is(err, components.ErrHostSuperseded):
		c.close(sessionErrorSuperseded, "session superseded on another runtime")
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeSessionSuperseded, "session has been superseded"))
	case err != nil && !errors.Is(err, components.ErrHostUnregistered):
		rt.log.WarnContext(ctx, "Failed to persist host draining state",
			slog.String("hostId", c.hostID),
			slog.Any("error", err),
		)
	}

	resp, err := req.ReplyWith(protocol.KindStartDrainResponse, protocol.StartDrainResponse{})
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to encode start drain response"))
	}
	return resp
}

// handleUnregister removes a host's provider registration once the host has finished draining all local actors and inbound turns
func (rt *Runtime) handleUnregister(parentCtx context.Context, c *hostConn, req *protocol.Envelope) *protocol.Envelope {
	c.setDraining()

	// Detach cancellation from the session context so a concurrent runtime shutdown does not abort an already-drained host's cleanup
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parentCtx), rt.providerRequestTimeout)
	defer cancel()
	err := rt.provider.UnregisterHost(ctx, c.hostID, components.UnregisterHostOpts{SessionID: c.sessionID})
	switch {
	case errors.Is(err, components.ErrHostSuperseded):
		rt.log.InfoContext(ctx, "Drained host is now owned by another session, leaving its registration in place", slog.String("hostId", c.hostID))
	case err != nil && !errors.Is(err, components.ErrHostUnregistered):
		rt.log.ErrorContext(ctx, "Failed to unregister drained host from provider",
			slog.String("hostId", c.hostID),
			slog.Any("error", err),
		)
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to unregister host"))
	}

	resp, err := req.ReplyWith(protocol.KindUnregisterHostResponse, protocol.UnregisterHostResponse{})
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to encode unregister response"))
	}
	return resp
}

// handleHealthCheck persists a periodic host health report, optionally updating the supported actor types
func (rt *Runtime) handleHealthCheck(parentCtx context.Context, c *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.HealthCheckRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode health check request"))
	}

	updateReq := components.UpdateActorHostReq{
		UpdateLastHealthCheck: true,
		Retry:                 payload.Retry,
		SessionID:             c.sessionID,
		// Once this runtime follows the latest level it supports, the floor can't rise past its own level while it's live, so there's nothing left to read
		ReturnFeatureFloor: rt.floor.Get() < featurelevels.Latest(),
	}

	// Record the level the host reports, capped by what its session presents, but only when it changed, since that's the only time a health check can raise the floor
	// Releases before feature levels omit the level
	if payload.FeatureLevel > 0 {
		level := hostFeatureLevel(payload.FeatureLevel, c.protocolVersion)
		if level != c.featureLevel() {
			updateReq.FeatureLevel = level
		}
	}

	// A non-nil actor type list replaces the host's supported types
	// A nil list leaves them unchanged
	if payload.ActorTypes != nil {
		updateReq.ActorTypes = protocolActorTypesToComponents(payload.ActorTypes)
		c.setActorTypes(payload.ActorTypes)
	}

	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	res, err := rt.provider.UpdateActorHost(ctx, c.hostID, updateReq)
	switch {
	case errors.Is(err, components.ErrHostSuperseded):
		c.close(sessionErrorSuperseded, "session superseded on another runtime")
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeSessionSuperseded, "session has been superseded"))
	case errors.Is(err, components.ErrHostUnregistered):
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeHostUnregistered, "host registration is no longer valid"))
	case err != nil:
		rt.log.ErrorContext(ctx, "Failed to persist health check", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to persist health check"))
	}

	// Remember the level the provider now has, so the next health check only sends it if it changes again
	if updateReq.FeatureLevel > 0 {
		c.setFeatureLevel(updateReq.FeatureLevel)
	}

	// Hand the floor to the feature floor loop, which applies it outside of this handler
	if updateReq.ReturnFeatureFloor {
		rt.reportFeatureFloor(res.FeatureFloor)
	}

	// Tell the host the floor this runtime has applied, so it turns on the features the floor reached
	return rt.reply(req, protocol.KindHealthCheckResponse, protocol.HealthCheckResponse{FeatureFloor: int(rt.floor.Get())})
}

// handleLookupActor resolves the placement of an actor, consulting the runtime placement cache when allowed
func (rt *Runtime) handleLookupActor(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.LookupActorRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode lookup request"))
	}
	err = ref.ValidateComponents(payload.ActorType, payload.ActorID)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	aRef := ref.NewActorRef(payload.ActorType, payload.ActorID)
	key := aRef.String()

	// The cache only serves allocating lookups
	// Active-only lookups always consult the provider
	useCache := rt.placementCache != nil && !payload.ActiveOnly
	if useCache && !payload.SkipCache {
		cached, ok := rt.placementCache.Get(key)
		// A cached host that has since started draining must not be served
		if ok && !rt.hostDraining(cached.HostID) {
			return rt.reply(req, protocol.KindLookupActorResponse, protocol.LookupActorResponse{
				HostID:        cached.HostID,
				Address:       cached.Address,
				IdleTimeoutMs: cached.IdleTimeoutMs,
			})
		}
	}

	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	res, err := rt.provider.LookupActor(ctx, aRef, components.LookupActorOpts{
		ActiveOnly: payload.ActiveOnly,
	})
	switch {
	case errors.Is(err, components.ErrNoHost):
		rt.deletePlacement(key)
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeNoHost, "no host is available to place the actor"))
	case errors.Is(err, components.ErrNoActor):
		// Only reachable for active-only lookups, and not retryable
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeActorNotActive, "actor is not currently active"))
	case err != nil:
		rt.deletePlacement(key)
		rt.log.ErrorContext(ctx, "Failed to look up actor", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to look up actor"))
	}

	// Never hand out a placement on a host that is draining on this runtime
	if rt.hostDraining(res.HostID) {
		rt.deletePlacement(key)
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeRetryLater, "actor is moving off a draining host").WithRetryAfter(rt.alarmsPollInterval))
	}

	// Always refresh the cache with the fresh placement
	if useCache {
		rt.placementCache.Set(key, &cachedPlacement{
			HostID:        res.HostID,
			Address:       res.Address,
			IdleTimeoutMs: res.IdleTimeout.Milliseconds(),
		}, rt.placementCacheTTL())
	}

	return rt.reply(req, protocol.KindLookupActorResponse, protocol.LookupActorResponse{
		HostID:        res.HostID,
		Address:       res.Address,
		IdleTimeoutMs: res.IdleTimeout.Milliseconds(),
	})
}

// handleRemoveActor clears the placement of an actor that the host has deactivated
// The host owns the actor lifecycle and tells the runtime once an actor is gone so callers stop being routed to it
func (rt *Runtime) handleRemoveActor(parentCtx context.Context, c *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.RemoveActorRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode remove actor request"))
	}
	err = ref.ValidateComponents(payload.ActorType, payload.ActorID)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	aRef := ref.NewActorRef(payload.ActorType, payload.ActorID)

	// Let any occurrence this actor has just run be finalized before its placement goes away
	// An actor that halts itself from its own handler sends this removal as soon as its turn ends, which can reach us before we have recorded the occurrence
	// Removing the placement drops the leases of the actor's alarms, so the occurrence would otherwise be left behind and delivered a second time
	rt.waitActorAlarmExecutions(parentCtx, aRef, rt.providerRequestTimeout)

	// Drop any cached placement so callers are no longer routed to the deactivated actor
	rt.deletePlacement(aRef.String())

	// Remove the actor from the provider's set of active placements only if it is still placed on the calling host
	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	err = rt.provider.RemoveActor(ctx, aRef, components.RemoveActorOpts{HostID: c.hostID})
	if errors.Is(err, components.ErrNoActor) {
		// The actor was already gone, which is the desired end state, so report it without treating it as a hard failure
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeActorNotActive, "actor is not currently active"))
	} else if err != nil {
		rt.log.ErrorContext(ctx, "Failed to remove actor", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to remove actor"))
	}

	return req.Reply(protocol.KindRemoveActorResponse, nil)
}

// handleGetAlarm retrieves an alarm's properties
func (rt *Runtime) handleGetAlarm(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.GetAlarmRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode get alarm request"))
	}

	err = ref.ValidateComponents(payload.ActorType, payload.ActorID, payload.Name)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	res, err := rt.provider.GetAlarm(ctx, ref.NewAlarmRef(payload.ActorType, payload.ActorID, payload.Name))
	if errors.Is(err, components.ErrNoAlarm) {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeAlarmNotFound, "alarm does not exist"))
	} else if err != nil {
		rt.log.ErrorContext(ctx, "Failed to get alarm", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to get alarm"))
	}

	return rt.reply(req, protocol.KindGetAlarmResponse, protocol.GetAlarmResponse{
		AlarmProperties: refAlarmPropsToProtocol(res.AlarmProperties),
	})
}

// handleSetAlarm creates or replaces an alarm
func (rt *Runtime) handleSetAlarm(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.SetAlarmRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode set alarm request"))
	}

	err = ref.ValidateComponents(payload.ActorType, payload.ActorID, payload.Name)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	// Give the provider every connected host when this runtime is ready to retain a lease
	alarmProperties := protocolAlarmPropsToRef(payload.AlarmProperties)
	setReq := components.SetAlarmReq{
		AlarmProperties: alarmProperties,
		Kind:            components.AlarmKindAlarm,
	}
	setReq.LeaseImmediate = rt.immediateLeaseHosts()

	// Store the alarm and acquire any immediate lease in the same provider operation
	alarmRef := ref.NewAlarmRef(payload.ActorType, payload.ActorID, payload.Name)
	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	lease, err := rt.provider.SetAlarm(ctx, alarmRef, setReq)
	if err != nil {
		rt.log.ErrorContext(ctx, "Failed to set alarm", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to set alarm"))
	}

	// Attempt the in-memory handoff while preserving durable success because an unqueued lease is fetched again after expiration
	if lease != nil {
		err = rt.enqueueAlarms(lease)
		if err != nil {
			rt.log.ErrorContext(ctx, "Failed to enqueue newly-created alarm - it will be fetched after the lease expires", slog.Any("error", err))
		}
	}

	return req.Reply(protocol.KindSetAlarmResponse, nil)
}

// handleDeleteAlarm removes an alarm
func (rt *Runtime) handleDeleteAlarm(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.DeleteAlarmRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode delete alarm request"))
	}

	err = ref.ValidateComponents(payload.ActorType, payload.ActorID, payload.Name)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	err = rt.provider.DeleteAlarm(ctx, ref.NewAlarmRef(payload.ActorType, payload.ActorID, payload.Name))
	if errors.Is(err, components.ErrNoAlarm) {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeAlarmNotFound, "alarm does not exist"))
	} else if err != nil {
		rt.log.ErrorContext(ctx, "Failed to delete alarm", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to delete alarm"))
	}

	return req.Reply(protocol.KindDeleteAlarmResponse, nil)
}

// handleDispatchJob creates a job, with its name resolved by the dispatching host
func (rt *Runtime) handleDispatchJob(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.DispatchJobRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode dispatch job request"))
	}

	// The dispatching host already resolved the name (idempotency key or a random one), so all three components must be valid ref parts
	err = ref.ValidateComponents(payload.ActorType, payload.ActorID, payload.Name)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	// Translate the wire properties into a job alarm row, with the Kind discriminator that drives delivery and dead-lettering
	setReq := components.SetAlarmReq{
		DueTime:   time.UnixMilli(payload.DueTimeUnixMs),
		Interval:  payload.Interval,
		Cron:      payload.Cron,
		Data:      payload.Data,
		Kind:      components.AlarmKindJob,
		JobMethod: payload.Method,
	}
	// A zero TTL on the wire means no deadline
	if payload.TTLUnixMs > 0 {
		ttl := time.UnixMilli(payload.TTLUnixMs)
		setReq.TTL = &ttl
	}
	if payload.InitialState != nil {
		setReq.InitialState = &components.InitialState{
			Data:           payload.InitialState.Data,
			WorkflowLabels: wireconv.WorkflowLabelsFromWire(payload.InitialState.WorkflowLabels),
		}
	}

	// Persist the job and acquire any immediate lease while keeping the ID stable for an idempotency-key re-dispatch
	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	jobID, created, err := rt.storeJob(ctx, ref.NewAlarmRef(payload.ActorType, payload.ActorID, payload.Name), setReq)
	if err != nil {
		rt.log.ErrorContext(ctx, "Failed to dispatch job", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to dispatch job"))
	}

	return rt.reply(req, protocol.KindDispatchJobResponse, protocol.DispatchJobResponse{
		JobID:   jobID,
		Created: created,
	})
}

// storeJob durably stores a job, offering it for an immediate lease to the hosts of this replica, and hands any immediate lease to the alarm processor
func (rt *Runtime) storeJob(ctx context.Context, aRef ref.AlarmRef, req components.SetAlarmReq) (jobID string, created bool, err error) {
	req.LeaseImmediate = rt.immediateLeaseHosts()
	jobID, created, lease, err := rt.provider.DispatchJob(ctx, aRef, req)
	if err != nil {
		return "", false, err
	}

	// Attempt the in-memory handoff while preserving the durable job ID because an unqueued lease is fetched again after expiration
	if lease != nil {
		err = rt.enqueueAlarms(lease)
		if err != nil {
			rt.log.ErrorContext(ctx, "Failed to enqueue newly-created job - it will be fetched after the lease expires", slog.Any("error", err))
		}
	}

	return jobID, created, nil
}

// handleGetJob retrieves a job by ID, spanning live and dead-lettered jobs
func (rt *Runtime) handleGetJob(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.GetJobRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode get job request"))
	}

	// The provider looks up live jobs in the alarms table and falls back to the dead-letter store
	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	res, err := rt.provider.GetJob(ctx, payload.JobID)
	if errors.Is(err, components.ErrNoJob) {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeJobNotFound, "job does not exist"))
	} else if err != nil {
		rt.log.ErrorContext(ctx, "Failed to get job", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to get job"))
	}

	return rt.reply(req, protocol.KindGetJobResponse, protocol.GetJobResponse{JobInfo: componentsJobInfoToProtocol(res)})
}

// handleListJobs lists the jobs for an actor
func (rt *Runtime) handleListJobs(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.ListJobsRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode list jobs request"))
	}

	err = ref.ValidateComponents(payload.ActorType, payload.ActorID)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	// The provider returns both live and dead-lettered jobs for the actor
	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	res, err := rt.provider.ListJobs(ctx, payload.ActorType, payload.ActorID)
	if err != nil {
		rt.log.ErrorContext(ctx, "Failed to list jobs", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to list jobs"))
	}

	// Convert each job to its wire DTO
	jobs := make([]protocol.JobInfo, len(res))
	for i := range res {
		jobs[i] = componentsJobInfoToProtocol(res[i])
	}

	return rt.reply(req, protocol.KindListJobsResponse, protocol.ListJobsResponse{
		Jobs: jobs,
	})
}

// handleRetryJob re-dispatches a dead-lettered job and removes its dead-letter record
func (rt *Runtime) handleRetryJob(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.RetryJobRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode retry job request"))
	}

	// The provider re-dispatches the dead job and removes its dead-letter record atomically, so a crash cannot duplicate the job
	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	newID, err := rt.provider.RetryDeadJob(ctx, payload.JobID)
	if errors.Is(err, components.ErrNoJob) {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeJobNotFound, "job does not exist"))
	} else if err != nil {
		rt.log.ErrorContext(ctx, "Failed to retry job", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to retry job"))
	}

	return rt.reply(req, protocol.KindRetryJobResponse, protocol.RetryJobResponse{JobID: newID})
}

// handleDeleteJob removes one of an actor's jobs, whatever state it is in
func (rt *Runtime) handleDeleteJob(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.DeleteJobRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode delete job request"))
	}

	err = ref.ValidateComponents(payload.ActorType, payload.ActorID)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	err = rt.provider.DeleteJob(ctx, payload.ActorType, payload.ActorID, payload.JobID, components.DeleteJobReq{LiveOnly: payload.LiveOnly})
	if errors.Is(err, components.ErrNoJob) {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeJobNotFound, "job does not exist"))
	} else if err != nil {
		rt.log.ErrorContext(ctx, "Failed to delete job", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to delete job"))
	}

	return req.Reply(protocol.KindDeleteJobResponse, nil)
}

// handleGetState retrieves an actor's persistent state
func (rt *Runtime) handleGetState(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.GetStateRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode get state request"))
	}

	err = ref.ValidateComponents(payload.ActorType, payload.ActorID)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	data, err := rt.provider.GetState(ctx, ref.NewActorRef(payload.ActorType, payload.ActorID))
	if errors.Is(err, components.ErrNoState) {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeStateNotFound, "no state found for the actor"))
	} else if err != nil {
		rt.log.ErrorContext(ctx, "Failed to get state", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to get state"))
	}

	return rt.reply(req, protocol.KindGetStateResponse, protocol.GetStateResponse{Data: data})
}

// handleSetState stores an actor's persistent state
func (rt *Runtime) handleSetState(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.SetStateRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode set state request"))
	}

	err = ref.ValidateComponents(payload.ActorType, payload.ActorID)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	opts := components.SetStateOpts{
		WorkflowLabels: wireconv.WorkflowLabelsFromWire(payload.WorkflowLabels),
		AppendEvents:   wireconv.WorkflowEventsFromWire(payload.AppendEvents),
	}
	if payload.TTLMs > 0 {
		opts.TTL = time.Duration(payload.TTLMs) * time.Millisecond
	}

	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	err = rt.provider.SetState(ctx, ref.NewActorRef(payload.ActorType, payload.ActorID), payload.Data, opts)
	if err != nil {
		rt.log.ErrorContext(ctx, "Failed to set state", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to set state"))
	}

	return req.Reply(protocol.KindSetStateResponse, nil)
}

// handleDeleteState removes an actor's persistent state
func (rt *Runtime) handleDeleteState(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.DeleteStateRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode delete state request"))
	}

	err = ref.ValidateComponents(payload.ActorType, payload.ActorID)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	err = rt.provider.DeleteState(ctx, ref.NewActorRef(payload.ActorType, payload.ActorID))
	if errors.Is(err, components.ErrNoState) {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeStateNotFound, "no state found for the actor"))
	} else if err != nil {
		rt.log.ErrorContext(ctx, "Failed to delete state", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to delete state"))
	}

	return req.Reply(protocol.KindDeleteStateResponse, nil)
}

// handleListStates lists the actors of a given type that have persistent state stored
func (rt *Runtime) handleListStates(parentCtx context.Context, _ *hostConn, req *protocol.Envelope) *protocol.Envelope {
	var payload protocol.ListStatesRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode list states request"))
	}

	// Only the actor type is validated here because After is a cursor rather than an actor reference, and an un-parseable one simply yields no results
	err = ref.ValidateComponents(payload.ActorType)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, err.Error()))
	}

	// The provider applies the default and maximum page size, so an unset or oversized limit is not an error here
	ctx, cancel := context.WithTimeout(parentCtx, rt.providerRequestTimeout)
	defer cancel()
	res, err := rt.provider.ListStates(ctx, components.ListStatesReq{
		ActorType:      payload.ActorType,
		IncludeData:    payload.IncludeData,
		WorkflowLabels: wireconv.WorkflowLabelsFromWire(payload.WorkflowLabels),
		After:          payload.After,
		Limit:          payload.Limit,
	})
	if err != nil {
		rt.log.ErrorContext(ctx, "Failed to list states", slog.Any("error", err))
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to list states"))
	}

	// Convert each state to its wire DTO
	states := make([]protocol.ActorStateInfo, len(res.States))
	for i := range res.States {
		states[i] = protocol.ActorStateInfo{
			ActorID: res.States[i].ActorID,
			Data:    res.States[i].Data,
		}
	}

	return rt.reply(req, protocol.KindListStatesResponse, protocol.ListStatesResponse{
		States:  states,
		HasMore: res.HasMore,
	})
}

// reply builds a response envelope of the given kind, falling back to an internal error if encoding fails
func (rt *Runtime) reply(req *protocol.Envelope, kind string, payload any) *protocol.Envelope {
	resp, err := req.ReplyWith(kind, payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to encode response"))
	}
	return resp
}

// hostDraining reports whether the given host is connected to this runtime and currently draining
func (rt *Runtime) hostDraining(hostID string) bool {
	c, ok := rt.hosts.Get(hostID)
	return ok && c.IsDraining()
}

// deletePlacement removes a cache entry when the cache is enabled
func (rt *Runtime) deletePlacement(key string) {
	if rt.placementCache != nil {
		rt.placementCache.Delete(key)
	}
}

// placementCacheTTL returns the TTL used for placement cache entries, bounded by the health check deadline
func (rt *Runtime) placementCacheTTL() time.Duration {
	return min(lookupCacheMaxTTL, rt.hostHealthCheckDeadline)
}
