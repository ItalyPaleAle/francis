package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	msgpack "github.com/vmihailenco/msgpack/v5"
)

// Versions of the wire protocol
// A host requests one explicitly in the envelope of its first registration frame, and the runtime echoes the exact version it accepted
const (
	// ProtocolVersionV1 authenticates with Ed25519 credentials: workload keys travel as raw Ed25519 keys and the JWT bootstrap proof is an Ed25519 signature
	// It's kept byte-compatible with releases before the ML-DSA-87 switch, and is removed together with the legacycrypto package
	ProtocolVersionV1 uint16 = 1
	// ProtocolVersionV2 authenticates with ML-DSA-87 credentials: workload keys travel as DER SubjectPublicKeyInfo and the JWT bootstrap proof is an ML-DSA-87 signature
	ProtocolVersionV2 uint16 = 2
)

// ProtocolVersion is the newest version of the wire protocol this node supports
const ProtocolVersion = ProtocolVersionV2

// Size limits for protocol messages
const (
	// MaxMessageSize is the maximum size of a single framed envelope on a stream
	// This bounds the in-memory buffer used when reading a message off the wire
	MaxMessageSize = 16 << 20 // 16 MiB
	// MaxHandshakeMessageSize bounds pre-authentication registration handshake frames so unauthenticated peers cannot trigger multi-megabyte buffer allocations
	MaxHandshakeMessageSize = 64 << 10 // 64 KiB
	// MaxPayloadSize is the maximum size of an envelope payload
	// It leaves headroom below MaxMessageSize for the envelope metadata itself
	MaxPayloadSize = MaxMessageSize - (64 << 10)
)

// Message kinds, grouped by traffic path so the allowed direction is obvious at a glance
// Every request has a matching response kind
// A request and its response are exchanged on a single dedicated stream, so a response is matched to its request by the stream it arrives on rather than by any identifier
// Errors are reported with KindError regardless of the request, so a receiver can classify a reply as success-vs-error from the Kind alone and only then decode the operation-specific payload
const (
	// Host -> Runtime requests

	KindRegisterHostAuth = "host.register.auth"
	KindRegisterHost     = "host.register"
	KindRenewCert        = "host.cert.renew"
	KindStartDrain       = "host.drain.start"
	KindUnregisterHost   = "host.unregister"
	KindHealthCheck      = "host.healthcheck"
	KindLookupActor      = "host.lookup"
	KindRemoveActor      = "host.actor.remove"
	KindGetAlarm         = "host.alarm.get"
	KindSetAlarm         = "host.alarm.set"
	KindDeleteAlarm      = "host.alarm.delete"
	KindDispatchJob      = "host.job.dispatch"
	KindGetJob           = "host.job.get"
	KindListJobs         = "host.job.list"
	KindRetryJob         = "host.job.retry"
	KindDeleteJob        = "host.job.delete"
	KindGetState         = "host.state.get"
	KindSetState         = "host.state.set"
	KindDeleteState      = "host.state.delete"
	KindListStates       = "host.state.list"

	// Host -> Runtime responses

	KindRegisterHostAuthChallenge = "host.register.auth.challenge"
	KindRegisterHostResponse      = "host.register.response"
	KindRenewCertResponse         = "host.cert.renew.response"
	KindStartDrainResponse        = "host.drain.start.response"
	KindUnregisterHostResponse    = "host.unregister.response"
	KindHealthCheckResponse       = "host.healthcheck.response"
	KindLookupActorResponse       = "host.lookup.response"
	KindRemoveActorResponse       = "host.actor.remove.response"
	KindGetAlarmResponse          = "host.alarm.get.response"
	KindSetAlarmResponse          = "host.alarm.set.response"
	KindDeleteAlarmResponse       = "host.alarm.delete.response"
	KindDispatchJobResponse       = "host.job.dispatch.response"
	KindGetJobResponse            = "host.job.get.response"
	KindListJobsResponse          = "host.job.list.response"
	KindRetryJobResponse          = "host.job.retry.response"
	KindDeleteJobResponse         = "host.job.delete.response"
	KindGetStateResponse          = "host.state.get.response"
	KindSetStateResponse          = "host.state.set.response"
	KindDeleteStateResponse       = "host.state.delete.response"
	KindListStatesResponse        = "host.state.list.response"

	// Runtime -> Host requests

	KindExecuteAlarm   = "runtime.alarm.execute"
	KindTerminateActor = "runtime.actor.terminate"
	KindJobFailed      = "runtime.job.failed"

	// Runtime -> Host responses

	KindExecuteAlarmResponse   = "runtime.alarm.execute.response"
	KindTerminateActorResponse = "runtime.actor.terminate.response"
	KindJobFailedResponse      = "runtime.job.failed.response"

	// Host -> Host

	KindInvokeActor         = "invoke.actor"
	KindInvokeActorResponse = "invoke.actor.response"

	// Error response, returned in place of any operation-specific response kind
	// These carry a serialized Error payload

	KindError = "error"
)

// Envelope is the shared wrapper for every protocol message
// It is encoded with MessagePack and framed with a length prefix on a stream
type Envelope struct {
	// ProtocolVersion records the protocol version of the node that encoded this message
	// The runtime negotiates the session version from it during the registration handshake
	// It is ignored on other messages
	ProtocolVersion uint16 `msgpack:"v"`
	// Kind identifies the message type
	Kind string `msgpack:"k"`
	// HostID is the stable identity of the host sending or targeted by the message
	HostID string `msgpack:"h,omitempty"`
	// SessionID identifies the runtime session, used to detect superseded sessions
	SessionID string `msgpack:"s,omitempty"`
	// TraceContext carries the W3C trace context (traceparent/tracestate/baggage) so a trace follows a request across hosts
	// It is populated only on requests and only when distributed tracing is enabled, so it stays absent otherwise
	TraceContext map[string]string `msgpack:"tc,omitempty"`
	// Payload is the MessagePack-encoded, kind-specific body
	Payload []byte `msgpack:"p,omitempty"`
}

// NewEnvelope returns a new envelope of the given kind carrying the pre-encoded payload
func NewEnvelope(kind string, payload []byte) *Envelope {
	return &Envelope{
		ProtocolVersion: ProtocolVersion,
		Kind:            kind,
		Payload:         payload,
	}
}

// NewRequest returns a new request envelope with the given payload object encoded as MessagePack
func NewRequest(kind string, payload any) (*Envelope, error) {
	e := NewEnvelope(kind, nil)
	err := e.SetPayload(payload)
	if err != nil {
		return nil, err
	}
	return e, nil
}

// Reply returns a response envelope of the given kind carrying the pre-encoded payload
// A request and its response share one dedicated stream, so the response carries no correlation identifier and is matched to the request by the stream it arrives on
func (*Envelope) Reply(kind string, payload []byte) *Envelope {
	return NewEnvelope(kind, payload)
}

// ReplyWith returns a response envelope of the given kind, encoding payload as MessagePack
// A nil payload produces an empty-bodied acknowledgement, which is how ack-only operations respond
func (e *Envelope) ReplyWith(kind string, payload any) (*Envelope, error) {
	r := e.Reply(kind, nil)
	err := r.SetPayload(payload)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// ErrorReply returns a KindError response carrying the structured error
func (e *Envelope) ErrorReply(perr *Error) *Envelope {
	// Marshal directly: if it somehow fails we still return a usable error envelope
	payload, err := Marshal(perr)
	if err != nil {
		payload, _ = Marshal(NewError(ErrCodeInternal, "failed to encode error"))
	}
	return e.Reply(KindError, payload)
}

// SetPayload encodes v as MessagePack and stores it as the envelope payload
// A nil value clears the payload
func (e *Envelope) SetPayload(v any) error {
	if v == nil {
		e.Payload = nil
		return nil
	}

	b, err := Marshal(v)
	if err != nil {
		return fmt.Errorf("failed to encode payload: %w", err)
	}
	if len(b) > MaxPayloadSize {
		return fmt.Errorf("payload size %d exceeds maximum %d", len(b), MaxPayloadSize)
	}

	e.Payload = b
	return nil
}

// DecodePayload decodes the envelope payload into v
// An empty payload is a no-op
func (e *Envelope) DecodePayload(v any) error {
	if len(e.Payload) == 0 {
		return nil
	}
	return Unmarshal(e.Payload, v)
}

// AsError returns the structured error carried by a KindError envelope
// The second return value is false if this envelope is not an error
func (e *Envelope) AsError() (*Error, bool) {
	if e.Kind != KindError {
		return nil, false
	}

	perr := &Error{}
	err := e.DecodePayload(perr)
	if err != nil {
		return NewError(ErrCodeInternal, "failed to decode error payload"), true
	}
	return perr, true
}

// NegotiateVersion validates a peer's requested protocol version and returns the version the session will use
// The session runs at exactly the version the peer requested, so older peers stay supported
// A missing version, or one newer than this node understands, is rejected: this node does not assume forward compatibility with a version it has never seen
func NegotiateVersion(peerVersion uint16) (uint16, error) {
	switch {
	case peerVersion == 0:
		return 0, errors.New("missing protocol version")
	case peerVersion > ProtocolVersion:
		return 0, fmt.Errorf("unsupported protocol version %d: this node supports up to %d", peerVersion, ProtocolVersion)
	default:
		return peerVersion, nil
	}
}

// NewEnvelopeVersion returns a new envelope of the given kind and protocol version carrying the pre-encoded payload
// Hosts use it to request a specific version on the registration stream, and to request a conversion renewal
func NewEnvelopeVersion(version uint16, kind string, payload []byte) *Envelope {
	e := NewEnvelope(kind, payload)
	e.ProtocolVersion = version
	return e
}

// Marshal encodes v using MessagePack
func Marshal(v any) ([]byte, error) {
	return msgpack.Marshal(v)
}

// Unmarshal decodes MessagePack-encoded data into v
func Unmarshal(data []byte, v any) error {
	return msgpack.Unmarshal(data, v)
}

// WriteMessage writes a length-prefixed, MessagePack-encoded envelope to w
// The frame is a big-endian uint32 length followed by the encoded envelope
func WriteMessage(w io.Writer, e *Envelope) error {
	b, err := Marshal(e)
	if err != nil {
		return fmt.Errorf("failed to encode envelope: %w", err)
	}
	if len(b) > MaxMessageSize {
		return fmt.Errorf("message size %d exceeds maximum %d", len(b), MaxMessageSize)
	}

	var lenBuf [4]byte
	// len(b) is bounded by MaxMessageSize above, well within uint32
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(b))) //nolint:gosec

	_, err = w.Write(lenBuf[:])
	if err != nil {
		return fmt.Errorf("failed to write message length: %w", err)
	}

	_, err = w.Write(b)
	if err != nil {
		return fmt.Errorf("failed to write message body: %w", err)
	}
	return nil
}

// ReadMessage reads a single length-prefixed envelope from r
// It returns io.EOF if the stream is closed cleanly before any byte is read
func ReadMessage(r io.Reader) (*Envelope, error) {
	return readMessage(r, MaxMessageSize)
}

func readMessage(r io.Reader, maxSize uint32) (*Envelope, error) {
	if maxSize == 0 || maxSize > MaxMessageSize {
		maxSize = MaxMessageSize
	}

	var lenBuf [4]byte
	_, err := io.ReadFull(r, lenBuf[:])
	if err != nil {
		return nil, err
	}

	n := binary.BigEndian.Uint32(lenBuf[:])
	if n > maxSize {
		return nil, fmt.Errorf("incoming message size %d exceeds maximum %d", n, maxSize)
	}

	buf := make([]byte, n)
	_, err = io.ReadFull(r, buf)
	if err != nil {
		return nil, fmt.Errorf("failed to read message body: %w", err)
	}

	e := &Envelope{}
	err = Unmarshal(buf, e)
	if err != nil {
		return nil, fmt.Errorf("failed to decode envelope: %w", err)
	}
	return e, nil
}
