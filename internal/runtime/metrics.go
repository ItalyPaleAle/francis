package runtime

import (
	"context"
	"crypto/tls"
	"strconv"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/tls/ca"
)

// runtimeMetrics holds the OpenTelemetry instruments recorded by the runtime
type runtimeMetrics struct {
	// rpcRequests counts host requests handled, tagged by message kind
	rpcRequests metric.Int64Counter
	// rpcDuration records how long each request took to handle, in seconds
	rpcDuration metric.Float64Histogram
	// alarmsExecuted counts alarms the runtime dispatched and completed
	alarmsExecuted metric.Int64Counter
	// hostsConnected tracks how many hosts are currently connected to the runtime
	hostsConnected metric.Int64UpDownCounter
	// featureFloor records the cluster feature floor this runtime follows
	featureFloor metric.Int64Gauge
	// hostSessions counts registered host sessions, tagged by the negotiated key exchange group, the algorithm of the host's certificate, and the protocol version
	hostSessions metric.Int64Counter
}

// newRuntimeMetrics creates the runtime instruments from the meter
// A no-op meter yields no-op instruments, so callers can record without nil checks
func newRuntimeMetrics(meter metric.Meter) (*runtimeMetrics, error) {
	rpcRequests, err := meter.Int64Counter(
		"francis.runtime.rpc.requests",
		metric.WithDescription("Number of host requests handled by the runtime"),
	)
	if err != nil {
		return nil, err
	}

	rpcDuration, err := meter.Float64Histogram(
		"francis.runtime.rpc.duration",
		metric.WithDescription("Duration of runtime request handling"),
		metric.WithUnit("s"),
	)
	if err != nil {
		return nil, err
	}

	alarmsExecuted, err := meter.Int64Counter(
		"francis.runtime.alarms.executed",
		metric.WithDescription("Number of alarms dispatched and completed by the runtime"),
	)
	if err != nil {
		return nil, err
	}

	hostsConnected, err := meter.Int64UpDownCounter(
		"francis.runtime.hosts.connected",
		metric.WithDescription("Number of hosts currently connected to the runtime"),
	)
	if err != nil {
		return nil, err
	}

	featureFloor, err := meter.Int64Gauge(
		"francis.runtime.feature.floor",
		metric.WithDescription("Cluster feature floor the runtime follows, the lowest feature level among live members, which decides the features the cluster uses"),
	)
	if err != nil {
		return nil, err
	}

	hostSessions, err := meter.Int64Counter(
		"francis.runtime.host.sessions",
		metric.WithDescription("Number of host sessions registered, by key exchange group, certificate algorithm, and protocol version"),
	)
	if err != nil {
		return nil, err
	}

	return &runtimeMetrics{
		rpcRequests:    rpcRequests,
		rpcDuration:    rpcDuration,
		alarmsExecuted: alarmsExecuted,
		hostsConnected: hostsConnected,
		featureFloor:   featureFloor,
		hostSessions:   hostSessions,
	}, nil
}

// recordFeatureFloor records the cluster feature floor
func (m *runtimeMetrics) recordFeatureFloor(floor components.FeatureLevel) {
	m.featureFloor.Record(context.Background(), int64(floor))
}

// recordHostSession records a registered host session with its negotiated key exchange group, the algorithm of the host's certificate, and its protocol version
// A host that bootstraps presents no certificate on the registration connection, which is recorded as "none"
func (m *runtimeMetrics) recordHostSession(ctx context.Context, group tls.CurveID, peerAlg ca.Algorithm, version uint16) {
	alg := string(peerAlg)
	if alg == "" {
		alg = "none"
	}
	m.hostSessions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("tls.group", group.String()),
		attribute.String("peer.algorithm", alg),
		attribute.String("protocol.version", strconv.Itoa(int(version))),
	))
}
