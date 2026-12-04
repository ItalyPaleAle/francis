package protocol

// This file defines the message DTOs for the Host -> Runtime traffic path
// Each host-initiated operation is paired with its response in this file
// Responses flow Runtime -> Host but belong to the host-initiated conversation
//
// All durations are expressed in milliseconds and all timestamps in Unix milliseconds so the wire format is unambiguous and language-neutral
// DTOs intentionally use explicit exported fields and never embed internal/ref types

// ActorRef references an actor by type and ID
type ActorRef struct {
	ActorType string `msgpack:"type"`
	ActorID   string `msgpack:"id"`
}

// AlarmRef references an alarm by actor type, actor ID, and alarm name
type AlarmRef struct {
	ActorType string `msgpack:"type"`
	ActorID   string `msgpack:"id"`
	Name      string `msgpack:"name"`
}

// AlarmProperties carries the mutable properties of an alarm
type AlarmProperties struct {
	// DueTimeUnixMs is the absolute due time in Unix milliseconds
	DueTimeUnixMs int64 `msgpack:"due"`
	// Interval is the repetition interval as an ISO8601-formatted duration string
	// Empty means non-repeating
	Interval string `msgpack:"interval,omitempty"`
	// TTLUnixMs is the absolute deadline for repeating alarms in Unix milliseconds
	// Zero means no deadline
	TTLUnixMs int64 `msgpack:"ttl,omitempty"`
	// Data is the opaque data associated with the alarm
	Data []byte `msgpack:"data,omitempty"`
}

// ActorHostType describes a supported actor type advertised by a host during registration
type ActorHostType struct {
	ActorType string `msgpack:"type"`
	// IdleTimeoutMs is the idle timeout in milliseconds
	// A negative value means no timeout
	IdleTimeoutMs int64 `msgpack:"idle,omitempty"`
	// ConcurrencyLimit is the maximum number of concurrent actors of this type
	// Zero means no limit
	ConcurrencyLimit int32 `msgpack:"limit,omitempty"`
	// DeactivationTimeoutMs is the deactivation timeout in milliseconds
	DeactivationTimeoutMs int64 `msgpack:"deact,omitempty"`
	// MaxAttempts is the maximum number of attempts when invoking the actor or executing alarms
	MaxAttempts int `msgpack:"maxAttempts,omitempty"`
	// CompletedJobRetentionMs is how long a job of this actor type keeps a record after it completes successfully, in milliseconds
	// Zero keeps no record at all, and a negative value keeps one that never expires
	CompletedJobRetentionMs int64 `msgpack:"completedJobRetention,omitempty"`
	// DeadLetteredJobRetentionMs is how long a job of this actor type keeps its record after it is dead-lettered, in milliseconds
	// A dead-lettered job is always recorded, so this only decides for how long
	// A negative value disables automatic deletion
	DeadLetteredJobRetentionMs int64 `msgpack:"deadLetteredJobRetention,omitempty"`
	// InitialRetryDelayMs is the initial retry delay after a failed attempt, in milliseconds
	InitialRetryDelayMs int64 `msgpack:"retryDelay,omitempty"`
}

// RegisterAuth carries a host's bootstrap credential at registration
// It is present only on the first registration of a host
// Once a host holds a workload certificate it reconnects with mTLS and omits this
type RegisterAuth struct {
	// Method is the bootstrap method, either "psk" or "jwt"
	Method string `msgpack:"method"`
	// Proof is the host's channel-bound proof: an HMAC proof for PSK, or for JWT a signature by WorkloadPubKey over the TLS channel binding and token (and, in v2, the submitted key)
	// The JWT proof is an Ed25519 signature in v1 and an ML-DSA-87 signature in v2
	Proof []byte `msgpack:"proof,omitempty"`
	// Token is the bearer token for the JWT method
	Token string `msgpack:"token,omitempty"`
}

// RegisterAuthBeginRequest opens the PSK challenge-response on a new session
// The host sends its nonce so the runtime can return a fresh server nonce for the channel-bound proof
type RegisterAuthBeginRequest struct {
	// Method is the bootstrap method the host intends to use
	Method string `msgpack:"method"`
	// ClientNonce is the host's random nonce for the PSK challenge-response
	ClientNonce []byte `msgpack:"cnonce,omitempty"`
}

// RegisterAuthChallengeResponse is the runtime's reply to RegisterAuthBeginRequest
// It carries only the server nonce so an unauthenticated caller never receives PSK-derived proof material before proving knowledge of the host PSK
type RegisterAuthChallengeResponse struct {
	// ServerNonce is the runtime's random nonce for the PSK challenge-response
	ServerNonce []byte `msgpack:"snonce,omitempty"`
}

// RegisterHostRequest registers or reattaches a host with the runtime
// The host's protocol version is carried by the envelope, so it is not duplicated here
type RegisterHostRequest struct {
	// PreviousHostID is set on reconnect to reattach to an existing host registration by stable identity
	PreviousHostID string `msgpack:"prevHostId,omitempty"`
	// Address is the peer address where this host accepts host-to-host invocations
	Address string `msgpack:"address"`
	// ActorTypes is the set of actor types the host can run
	ActorTypes []ActorHostType `msgpack:"actorTypes,omitempty"`
	// Auth is the bootstrap credential, omitted on an mTLS reconnect where identity comes from the client certificate
	Auth RegisterAuth `msgpack:"auth,omitempty"`
	// WorkloadPubKey is the host's freshly-generated public key the runtime signs into a workload certificate
	// In v1 it's a raw Ed25519 key, and in v2 an ML-DSA-87 key encoded as DER SubjectPublicKeyInfo
	// It is omitted on an mTLS reconnect that does not need a new certificate
	WorkloadPubKey []byte `msgpack:"wlpub,omitempty"`
	// FeatureLevel is the host's feature level, the highest level it supports and can use right now, which counts toward the cluster feature floor
	// Releases before feature levels omit it, and runtimes count them as level 1, while those releases ignore the field
	FeatureLevel int `msgpack:"fl,omitempty"`
	// PinnedAlgorithms lists the algorithms of the roots the host pins, so the cluster can flag hosts that still pin Ed25519 after the switch
	PinnedAlgorithms []string `msgpack:"pins,omitempty"`
}

// RegisterHostResponse is the runtime's response to RegisterHostRequest
type RegisterHostResponse struct {
	// CryptoBundles carries the trust anchors of the other algorithm, which releases before the switch to ML-DSA-87 ignore
	CryptoBundles

	// HostID is the provider-backed stable host identity
	HostID string `msgpack:"hostId"`
	// SessionID identifies this runtime session and is echoed on subsequent messages so the runtime can detect a superseded session
	SessionID string `msgpack:"sessionId"`
	// ProtocolVersion is the negotiated protocol version both ends will use
	ProtocolVersion uint16 `msgpack:"v"`
	// HealthCheckDeadlineMs is the maximum interval between successful health checks, in milliseconds
	HealthCheckDeadlineMs int64 `msgpack:"healthDeadline"`
	// Reattached is true if the runtime reattached to an existing registration rather than creating a new one
	Reattached bool `msgpack:"reattached,omitempty"`
	// WorkloadCertDER is the host's newly issued workload certificate, omitted when no new certificate was issued
	WorkloadCertDER []byte `msgpack:"wlcert,omitempty"`
	// CABundlePEM is the set of trust anchors for the session's algorithm, carrying more than one entry during a root rotation
	// In v1 it holds only Ed25519 roots, so releases before the switch can parse it, and in v2 only ML-DSA-87 roots
	CABundlePEM [][]byte `msgpack:"cabundle,omitempty"`
	// CertNotAfterMs is the workload certificate's expiry in Unix milliseconds, used to schedule renewal
	CertNotAfterMs int64 `msgpack:"certExp,omitempty"`
	// ServerProof is the runtime's channel-bound HMAC proof for PSK bootstrap, sent only after the host's proof has been verified
	ServerProof []byte `msgpack:"sproof,omitempty"`
	// FeatureFloor is the cluster feature floor as the runtime knows it, which hosts follow and releases before feature levels ignore
	FeatureFloor int `msgpack:"floor,omitempty"`
}

// CryptoBundles carries the trust anchors a session's main bundle doesn't
// A host applies each partition only under the rules of its trust store, so a session authenticated with Ed25519 can never change ML-DSA-87 trust
type CryptoBundles struct {
	// PQCABundlePEM holds the ML-DSA-87 roots on a v1 session, whose main bundle holds the Ed25519 roots
	PQCABundlePEM [][]byte `msgpack:"pqcabundle,omitempty"`
	// LegacyCABundlePEM holds the Ed25519 roots on a v2 session while the floor is below 3
	// When RetireLegacy is set instead, the cluster has retired Ed25519 and the host drops those roots
	LegacyCABundlePEM [][]byte `msgpack:"edcabundle,omitempty"`
	// RetireLegacy tells the host to drop its Ed25519 roots, which it accepts only on a session authenticated with ML-DSA-87
	RetireLegacy bool `msgpack:"retireEd,omitempty"`
}

// RenewCertRequest asks the runtime for a fresh workload certificate over an already authenticated session
// The key's encoding follows the version of the request envelope, which matches the session's version, except for a conversion renewal: a v2 request on a v1 session, which exchanges an Ed25519 credential for an ML-DSA-87 one once the cluster floor reaches 2
type RenewCertRequest struct {
	// WorkloadPubKey is the host's public key for the renewed certificate, which may be a freshly rotated key
	WorkloadPubKey []byte `msgpack:"wlpub"`
}

// RenewCertResponse carries a renewed workload certificate and the current trust bundle
type RenewCertResponse struct {
	// CryptoBundles carries the trust anchors of the other algorithm, which releases before the switch to ML-DSA-87 ignore
	CryptoBundles

	// WorkloadCertDER is the renewed workload certificate
	WorkloadCertDER []byte `msgpack:"wlcert"`
	// CABundlePEM is the current set of trust anchors for the algorithm of the renewed certificate
	CABundlePEM [][]byte `msgpack:"cabundle"`
	// CertNotAfterMs is the renewed certificate's expiry in Unix milliseconds
	CertNotAfterMs int64 `msgpack:"certExp"`
	// FeatureFloor is the cluster feature floor as the runtime knows it, which hosts follow and releases before feature levels ignore
	FeatureFloor int `msgpack:"floor,omitempty"`
}

// StartDrainRequest notifies the runtime that the host is beginning a graceful drain
// Existing actor placements remain active while the host drains, and new placements and alarm leases stop targeting it
type StartDrainRequest struct {
	// DrainTimeoutMs is an optional hint for how long the host expects to take to drain, in milliseconds
	DrainTimeoutMs int64 `msgpack:"drain,omitempty"`
}

// StartDrainResponse acknowledges that the runtime has marked the host draining
type StartDrainResponse struct {
	// DrainDeadlineUnixMs is when the runtime expects the host to have finished draining, in Unix milliseconds
	DrainDeadlineUnixMs int64 `msgpack:"drainDeadline,omitempty"`
}

// UnregisterHostRequest completes a graceful shutdown once all local actors and inbound turns on the host have finished draining
type UnregisterHostRequest struct {
	// DrainTimeoutMs is retained for wire compatibility with earlier callers
	DrainTimeoutMs int64 `msgpack:"drain,omitempty"`
}

// UnregisterHostResponse acknowledges that the drained host registration has been removed from the provider
type UnregisterHostResponse struct {
	// DrainDeadlineUnixMs is retained for wire compatibility with earlier callers
	DrainDeadlineUnixMs int64 `msgpack:"drainDeadline,omitempty"`
}

// HealthCheckRequest is a periodic health report from the host to the runtime
type HealthCheckRequest struct {
	// ActorTypes optionally replaces the set of supported actor types, when non-nil
	ActorTypes []ActorHostType `msgpack:"actorTypes,omitempty"`
	// Retry indicates this request repeats an earlier attempt that failed without a definitive answer
	Retry bool `msgpack:"retry,omitempty"`
	// FeatureLevel is the host's current feature level, which releases before feature levels omit
	FeatureLevel int `msgpack:"fl,omitempty"`
}

// HealthCheckResponse acknowledges a health report
// Releases before feature levels sent no payload and ignore one
type HealthCheckResponse struct {
	// FeatureFloor is the cluster feature floor as the runtime knows it, which hosts follow
	FeatureFloor int `msgpack:"floor,omitempty"`
}

// LookupActorRequest asks the runtime for the placement of an actor
type LookupActorRequest struct {
	ActorType string `msgpack:"type"`
	ActorID   string `msgpack:"id"`
	// ActiveOnly looks up only actors that are already active and does not allocate a new placement
	ActiveOnly bool `msgpack:"activeOnly,omitempty"`
	// SkipCache bypasses any runtime-side placement cache and forces a fresh provider lookup
	// Hosts set this when retrying after a stale-placement failure and on the receiving side of a peer invocation to authoritatively confirm ownership before activating an actor
	SkipCache bool `msgpack:"skipCache,omitempty"`
}

// LookupActorResponse carries the resolved placement for an actor
type LookupActorResponse struct {
	// HostID is the stable identity of the host that owns the actor
	HostID string `msgpack:"hostId"`
	// Address is the peer address of the owning host
	Address string `msgpack:"address"`
	// IdleTimeoutMs is the absolute idle timeout for the actor type, in milliseconds
	IdleTimeoutMs int64 `msgpack:"idle,omitempty"`
}

// RemoveActorRequest notifies the runtime that an actor has been deactivated on the sending host
// The host owns the actor lifecycle, so this clears the placement the runtime holds for the actor
type RemoveActorRequest struct {
	ActorRef
}

// GetAlarmRequest retrieves an alarm
type GetAlarmRequest struct {
	AlarmRef
}

// GetAlarmResponse carries the properties of a retrieved alarm
type GetAlarmResponse struct {
	AlarmProperties
}

// SetAlarmRequest creates or replaces an alarm
type SetAlarmRequest struct {
	AlarmRef
	AlarmProperties
}

// DeleteAlarmRequest deletes an alarm
type DeleteAlarmRequest struct {
	AlarmRef
}

// JobProperties carries the resolved scheduling properties of a dispatched job
type JobProperties struct {
	// DueTimeUnixMs is the absolute first-run time in Unix milliseconds
	DueTimeUnixMs int64 `msgpack:"due,omitempty"`
	// Interval is the repetition interval as an ISO8601-formatted duration string
	Interval string `msgpack:"interval,omitempty"`
	// TTLUnixMs is the absolute deadline for repeating jobs in Unix milliseconds
	TTLUnixMs int64 `msgpack:"ttl,omitempty"`
	// Cron is a standard cron expression for repeating jobs
	Cron string `msgpack:"cron,omitempty"`
	// Data is the opaque, MessagePack-encoded job input
	Data []byte `msgpack:"data,omitempty"`
}

// JobInfo carries the properties of a job over the wire
type JobInfo struct {
	JobID     string `msgpack:"jobId"`
	ActorType string `msgpack:"type"`
	ActorID   string `msgpack:"id"`
	Method    string `msgpack:"method"`
	// Status is the job lifecycle stage: 0 pending, 1 active, 2 completed, 3 dead-lettered
	Status          int    `msgpack:"status"`
	DueTimeUnixMs   int64  `msgpack:"due,omitempty"`
	Interval        string `msgpack:"interval,omitempty"`
	Cron            string `msgpack:"cron,omitempty"`
	Attempts        int    `msgpack:"attempts,omitempty"`
	LastError       string `msgpack:"lastError,omitempty"`
	CreatedAtUnixMs int64  `msgpack:"createdAt,omitempty"`
	// EndedAtUnixMs is when the job reached its terminal status (unset for a live job)
	EndedAtUnixMs int64 `msgpack:"endedAt,omitempty"`
}

// DispatchJobRequest creates a job, with the alarm name resolved by the host (idempotency key or a random name)
type DispatchJobRequest struct {
	JobProperties

	ActorType string `msgpack:"type"`
	ActorID   string `msgpack:"id"`
	Method    string `msgpack:"method"`
	Name      string `msgpack:"name"`

	// InitialState is stored as the actor's state together with the job when the actor has no state yet, set only by Francis' own built-in actors
	InitialState *InitialState `msgpack:"initialState,omitempty"`
}

// InitialState is actor state stored together with a dispatched job
type InitialState struct {
	// Data is the msgpack-encoded state
	Data []byte `msgpack:"data"`
	// WorkflowLabels is the workflow engine's labels for the state row
	WorkflowLabels *WorkflowLabels `msgpack:"workflowLabels,omitempty"`
}

// DispatchJobResponse carries the server-issued job ID
type DispatchJobResponse struct {
	JobID string `msgpack:"jobId"`
	// Created reports whether this call inserted the job, rather than coalescing onto a live one that already held its idempotency key
	Created bool `msgpack:"created,omitempty"`
}

// GetJobRequest retrieves a job by ID
type GetJobRequest struct {
	JobID string `msgpack:"jobId"`
}

// GetJobResponse carries a retrieved job
type GetJobResponse struct {
	JobInfo
}

// ListJobsRequest lists the jobs for an actor
type ListJobsRequest struct {
	ActorRef
}

// ListJobsResponse carries the jobs for an actor
type ListJobsResponse struct {
	Jobs []JobInfo `msgpack:"jobs,omitempty"`
}

// RetryJobRequest re-dispatches a dead-lettered job
type RetryJobRequest struct {
	JobID string `msgpack:"jobId"`
}

// RetryJobResponse carries the ID of the newly dispatched job
type RetryJobResponse struct {
	JobID string `msgpack:"jobId"`
}

// DeleteJobRequest removes one of an actor's jobs, in the states the request asks for
type DeleteJobRequest struct {
	ActorType string `msgpack:"type"`
	ActorID   string `msgpack:"id"`
	JobID     string `msgpack:"jobId"`
	// LiveOnly restricts the removal to a job that has not ended yet
	LiveOnly bool `msgpack:"liveOnly,omitempty"`
}

// GetStateRequest retrieves the persistent state of an actor
type GetStateRequest struct {
	ActorRef
}

// GetStateResponse carries the persistent state of an actor
type GetStateResponse struct {
	Data []byte `msgpack:"data,omitempty"`
}

// SetStateRequest sets the persistent state of an actor
type SetStateRequest struct {
	ActorRef

	// Data is the MessagePack-encoded actor state
	Data []byte `msgpack:"data,omitempty"`
	// TTLMs is an optional time-to-live for the state, in milliseconds
	// Zero means no TTL
	TTLMs int64 `msgpack:"ttl,omitempty"`
	// WorkflowLabels is the workflow engine's labels for the row, set only by Francis' own workflow engine
	WorkflowLabels *WorkflowLabels `msgpack:"workflowLabels,omitempty"`
	// AppendEvents are workflow events written in the same transaction as the state, set only by Francis' own workflow engine
	AppendEvents []WorkflowEvent `msgpack:"appendEvents,omitempty"`
}

// WorkflowEvent is one workflow history event as it travels on the wire
type WorkflowEvent struct {
	Seq          int64  `msgpack:"seq"`
	TimeUnixNano int64  `msgpack:"time"`
	Kind         string `msgpack:"kind"`
	Data         []byte `msgpack:"data,omitempty"`
}

// WorkflowLabels is the workflow engine's label set as it travels on the wire
// It restates the same closed set of fields as components.WorkflowLabels, so the wire format stays independent of the provider interface
type WorkflowLabels struct {
	Status  string `msgpack:"status,omitempty"`
	Version int    `msgpack:"version,omitempty"`
	Parent  string `msgpack:"parent,omitempty"`
	Created string `msgpack:"created,omitempty"`
}

// DeleteStateRequest deletes the persistent state of an actor
type DeleteStateRequest struct {
	ActorRef
}

// ListStatesRequest lists the actors of a given type that have persistent state stored
type ListStatesRequest struct {
	ActorType string `msgpack:"type"`
	// IncludeData requests the stored state data alongside each actor ID
	IncludeData bool `msgpack:"includeData,omitempty"`
	// WorkflowLabels restricts the listing to rows whose workflow labels match every field it sets
	WorkflowLabels *WorkflowLabels `msgpack:"workflowLabels,omitempty"`
	// After is the pagination cursor, and only actor IDs sorting strictly after it are returned
	After string `msgpack:"after,omitempty"`
	// Limit is the maximum number of states to return, where zero means the provider's default
	Limit int `msgpack:"limit,omitempty"`
}

// ListStatesResponse carries a page of actor states
type ListStatesResponse struct {
	States []ActorStateInfo `msgpack:"states,omitempty"`
	// HasMore is true when more states exist after the last one in this page
	HasMore bool `msgpack:"hasMore,omitempty"`
}

// ActorStateInfo carries the stored state of a single actor
type ActorStateInfo struct {
	ActorID string `msgpack:"id"`
	// Data is the MessagePack-encoded actor state, set only when it was requested
	Data []byte `msgpack:"data,omitempty"`
}
