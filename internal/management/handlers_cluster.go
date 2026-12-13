package management

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/italypaleale/francis/builtin/workflow"
	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/protocol"
)

// summaryCountCap bounds each count in the cluster summary, so a large collection costs the provider a bounded amount of work
const summaryCountCap = 10_000

// boundedCountJSON is a count that stops at summaryCountCap
//
//	@Description	A count that stops at 10,000.
type boundedCountJSON struct {
	Count int `json:"count"`
	// True when the count reached the cap, so the real count is at least `count`
	Truncated bool `json:"truncated"`
} //	@name	BoundedCount

type exclusiveLeaseJSON struct {
	Owner     string    `json:"owner"`
	ExpiresAt time.Time `json:"expiresAt" format:"date-time"`
} //	@name	ExclusiveLease

type clusterHostsJSON struct {
	Total       int `json:"total"`
	Connected   int `json:"connected"`
	Draining    int `json:"draining"`
	Unreachable int `json:"unreachable"`
} //	@name	ClusterHosts

// clusterFeatureLevelsJSON reports the cluster feature floor and the number of hosts at each feature level
//
//	@Description	The cluster feature floor and the number of hosts at each feature level.
//	@Description	Each member reports the highest feature level it currently supports, and features for a level are enabled cluster-wide once the floor reaches that level.
type clusterFeatureLevelsJSON struct {
	// The cluster feature floor (the minimum feature level across live members)
	Floor int `json:"floor" minimum:"0"`
	// The highest feature level supported by the replica serving this request
	Latest int `json:"latest" minimum:"0"`
	// Number of hosts at each feature level, keyed by level (levels 0 through `latest` are always present)
	HostLevels map[string]int `json:"hostLevels"`
} //	@name	ClusterFeatureLevels

// clusterActorTypesJSON counts the actor types that live hosts registered
//
//	@Description	The actor types that live hosts registered, each counted once however many hosts serve it.
type clusterActorTypesJSON struct {
	// The number of distinct actor types
	Total int `json:"total"`
	// How many of them are built into Francis, such as workflow actors
	BuiltIn int `json:"builtIn"`
} //	@name	ClusterActorTypes

type clusterActivationsJSON struct {
	// The number of in-memory activations reported by the hosts that answered
	Live int `json:"live"`
	// True when some hosts were unreachable or could not be queried, so `live` is a lower bound
	Partial bool            `json:"partial"`
	Errors  []hostErrorJSON `json:"errors"`
} //	@name	ClusterActivations

type clusterSummaryJSON struct {
	// `remote` is a cluster of hosts connected to standalone runtime replicas; `local` is a cluster of hosts that embed the provider and talk to each other directly
	Topology string `json:"topology" enums:"remote,local"`
	// The holder of the cluster exclusive-access lease, `null` when none is held; while held, actions are refused
	ExclusiveLease *exclusiveLeaseJSON `json:"exclusiveLease" extensions:"x-nullable"`
	// The number of runtime replicas with a live membership, `null` in the local topology
	Runtimes      *int                     `json:"runtimes" extensions:"x-nullable"`
	Hosts         clusterHostsJSON         `json:"hosts"`
	FeatureLevels clusterFeatureLevelsJSON `json:"featureLevels"`
	ActorTypes    clusterActorTypesJSON    `json:"actorTypes"`
	// Total placements across all hosts, from the provider
	Placements  int                    `json:"placements"`
	Activations clusterActivationsJSON `json:"activations"`
	// Job counts keyed by status (`pending`, `active`, `completed`, `dead`), with every key always present
	Jobs map[string]boundedCountJSON `json:"jobs"`
	// Instance counts keyed by workflow name, then by status, omitting statuses with no instances
	Workflows  map[string]map[string]boundedCountJSON `json:"workflows"`
	ObservedAt time.Time                              `json:"observedAt" format:"date-time"`
} //	@name	ClusterSummary

// handleClusterSummary serves GET /api/v1/cluster/summary
//
//	@Summary		Get a cluster summary
//	@ID				getClusterSummary
//	@Description	Requires scope `cluster:read`.
//	@Description
//	@Description		Summarizes the cluster: topology, exclusive-access lease, runtime replicas, hosts by state, the feature floor and hosts by feature level, the actor types the hosts registered, placements, live activations, jobs by status, and workflow instances by status.
//	@Description		Job and workflow instance counts stop at 10,000 per bucket (`truncated: true` then means the real count is at least `count`).
//	@Description		The live activation count is collected from the hosts that are not unreachable; when some host could not be queried, `activations.partial` is `true` and `activations.live` is a lower bound.
//	@Description		The counts are gathered from separate reads and are not transactionally consistent with each other.
//	@Tags				Cluster
//	@Security			bearerAuth
//	@x-required-scope	"cluster:read"
//	@Produce			json
//	@Success			200	{object}	clusterSummaryJSON	"The cluster summary"
//	@Failure			401	{object}	apiError			"`unauthorized`: the bearer token is missing or unknown"
//	@Failure			403	{object}	apiError			"`forbidden`: the token does not grant the scope the route requires"
//	@Failure			500	{object}	apiError			"`internal`: an unexpected server error"
//	@Failure			503	{object}	apiError			"`hostUnavailable`: the host, or the runtime owning its session, could not be reached or was too busy; retryable"
//	@Failure			504	{object}	apiError			"`timeout`: the request timed out; retryable"
//	@Header				all	{string}	X-Request-Id		"A unique ID assigned to the request, also returned as requestId in error bodies and recorded in audit logs"
//	@Header				401	{string}	WWW-Authenticate	"Always Bearer realm="francis-management" when the token is missing or unknown"
//	@Router				/api/v1/cluster/summary [get]
func (s *Server) handleClusterSummary(w http.ResponseWriter, r *http.Request) *apiError {
	ctx := r.Context()
	provider := s.backend.Provider()

	res := clusterSummaryJSON{
		Topology: string(s.backend.Topology()),
		FeatureLevels: clusterFeatureLevelsJSON{
			Latest:     int(featurelevels.Latest()),
			HostLevels: make(map[string]int, int(featurelevels.Latest())+1),
		},
		Activations: clusterActivationsJSON{
			Errors: []hostErrorJSON{},
		},
		Jobs:      map[string]boundedCountJSON{},
		Workflows: map[string]map[string]boundedCountJSON{},
	}

	lease, err := provider.GetExclusiveLease(ctx)
	if err != nil {
		return s.fail(r, "failed to read the exclusive lease", err)
	}
	if lease.IsHeld() {
		res.ExclusiveLease = &exclusiveLeaseJSON{Owner: lease.Owner, ExpiresAt: lease.ExpiresAt.UTC()}
	}

	floor, err := provider.GetFeatureFloor(ctx)
	if err != nil {
		return s.fail(r, "failed to read the cluster feature floor", err)
	}
	res.FeatureLevels.Floor = int(floor.Normalize())
	for l := components.FeatureLevel(0); l <= featurelevels.Latest(); l++ {
		res.FeatureLevels.HostLevels[strconv.Itoa(int(l))] = 0
	}

	runtimes, err := s.backend.Runtimes(ctx)
	switch {
	case errors.Is(err, ErrNotApplicable):
		// The local topology has no runtime replicas
	case err != nil:
		return s.fail(r, "failed to list runtimes", err)
	default:
		n := len(runtimes)
		res.Runtimes = &n
	}

	// Count hosts by state, actor types and placements from the provider
	hosts, err := s.listAllHosts(ctx)
	if err != nil {
		return s.fail(r, "failed to list hosts", err)
	}

	reach := s.backend.HostReachability(ctx, hosts)
	reachable := make([]components.HostDetails, 0, len(hosts))
	actorTypes := map[string]struct{}{}
	res.Hosts.Total = len(hosts)
	for _, h := range hosts {
		item := newHost(h, reach[h.HostID])
		switch item.State {
		case HostStateConnected:
			res.Hosts.Connected++
		case HostStateDraining:
			res.Hosts.Draining++
		case HostStateUnreachable:
			res.Hosts.Unreachable++
		}
		res.Placements += item.PlacementCount
		res.FeatureLevels.HostLevels[strconv.Itoa(item.FeatureLevel)]++
		if item.State != HostStateUnreachable {
			reachable = append(reachable, h)
		}

		// A type served by several hosts is counted once
		for _, t := range h.ActorTypes {
			_, seen := actorTypes[t.ActorType]
			if seen {
				continue
			}
			actorTypes[t.ActorType] = struct{}{}
			res.ActorTypes.Total++
			if ref.IsBuiltInActorType(t.ActorType) {
				res.ActorTypes.BuiltIn++
			}
		}
	}

	// Count live activations from the hosts, without listing them
	for _, sr := range s.snapshotHosts(ctx, reachable, protocol.HostSnapshotRequest{SkipActivations: true}) {
		if sr.Err != nil {
			res.Activations.Partial = true
			res.Activations.Errors = append(res.Activations.Errors, newHostError(sr.Host.HostID, sr.Err))
			continue
		}
		res.Activations.Live += sr.Snapshot.ActiveCount
	}
	if len(reachable) < len(hosts) {
		res.Activations.Partial = true
	}

	// Count jobs by status
	for _, status := range []components.JobStatus{components.JobStatusPending, components.JobStatusActive, components.JobStatusCompleted, components.JobStatusDeadLettered} {
		count, err := countJobs(ctx, provider, status)
		if err != nil {
			return s.fail(r, "failed to count jobs", err)
		}
		res.Jobs[string(status)] = count
	}

	// Count workflow instances by status, through the labels of the orchestrators' state
	types, err := provider.ListStateActorTypes(ctx, workflow.ActorTypePrefix)
	if err != nil {
		return s.fail(r, "failed to list workflow types", err)
	}
	for _, t := range types {
		name, role, _, ok := workflow.ParseActorType(t)
		if !ok || role != workflow.RoleOrchestrator {
			continue
		}

		counts, err := countWorkflowInstances(ctx, provider, t)
		if err != nil {
			return s.fail(r, "failed to count workflow instances", err)
		}
		res.Workflows[name] = counts
	}

	res.ObservedAt = s.clock.Now().UTC()

	writeJSON(w, http.StatusOK, res)
	return nil
}

// boundedCount turns a count bounded at summaryCountCap+1 into a count that stops at summaryCountCap
func boundedCount(n int) boundedCountJSON {
	if n > summaryCountCap {
		return boundedCountJSON{Count: summaryCountCap, Truncated: true}
	}

	return boundedCountJSON{Count: n}
}

// countJobs counts the jobs in a status, up to summaryCountCap
func countJobs(ctx context.Context, provider components.ManagementProvider, status components.JobStatus) (boundedCountJSON, error) {
	// Counting one past the cap tells a count that reached the cap apart from one that exceeded it
	n, err := provider.CountJobs(ctx, components.CountJobsReq{
		Status: status,
		Limit:  summaryCountCap + 1,
	})
	if err != nil {
		return boundedCountJSON{}, err
	}

	return boundedCount(n), nil
}

// countWorkflowInstances counts the instances of an orchestrator type by status, leaving out the statuses with no instances
func countWorkflowInstances(ctx context.Context, provider components.ManagementProvider, actorType string) (map[string]boundedCountJSON, error) {
	counts := map[string]boundedCountJSON{}
	for _, status := range []workflow.Status{
		workflow.StatusPending,
		workflow.StatusRunning,
		workflow.StatusSuspended,
		workflow.StatusCompensating,
		workflow.StatusCompleted,
		workflow.StatusFailed,
		workflow.StatusCancelled,
	} {
		n, err := provider.CountStates(ctx, components.CountStatesReq{
			ActorType:      actorType,
			WorkflowLabels: &components.WorkflowLabels{Status: string(status)},
			Limit:          summaryCountCap + 1,
		})
		if err != nil {
			return nil, err
		}

		if n > 0 {
			counts[string(status)] = boundedCount(n)
		}
	}

	return counts, nil
}

// clusterCAJSON is the cluster CA that remote hosts pin
//
//	@Description	The root certificates of the cluster CA, which remote hosts pin with `remote.WithPinnedCA` to trust the runtimes on their first connection.
//	@Description	They're derived from the runtime PSKs, and are the same roots `francis print-ca` prints.
type clusterCAJSON struct {
	// The PEM bundle to pin: every root that isn't retired, each preceded by a comment line with its algorithm and fingerprint, as `francis print-ca` prints them
	Bundle string `json:"bundle"`
	// Every root of the cluster CA, ML-DSA-87 first, in the order `francis print-ca` prints them
	Roots []caRootJSON `json:"roots"`
} //	@name	ClusterCA

// caRootJSON is a root certificate of the cluster CA
type caRootJSON struct {
	// The root's signature algorithm
	Algorithm string `json:"algorithm" enums:"ML-DSA-87,Ed25519"`
	// SHA-256 fingerprint of the certificate, in the format `openssl x509 -fingerprint -sha256` prints
	Fingerprint string `json:"fingerprint"`
	// True for the root derived from the first runtime PSK, which issues new certificates of its algorithm
	Primary bool `json:"primary"`
	// True for an Ed25519 root once the cluster has retired Ed25519 at feature level 2, which remote hosts should stop pinning
	Retired bool `json:"retired"`
	// The PEM-encoded certificate
	PEM string `json:"pem"`
} //	@name	CARoot

// handleClusterCA serves GET /api/v1/cluster/ca
//
//	@Summary			Get the cluster CA to pin
//	@ID					getClusterCA
//	@Description		Requires scope `cluster:read`.
//	@Description
//	@Description		Returns the root certificates that remote hosts pin with `remote.WithPinnedCA` to verify the runtime on their first connection, and `bundle`, the PEM bundle to pin.
//	@Description		Anyone who can tamper with the response can make hosts trust a CA of their choosing, so only fetch it over HTTPS or from the same machine, or use `francis print-ca`, which derives the same roots from the runtime PSKs offline.
//	@Description		In the local topology no host pins a root, and the endpoint returns `404 notApplicable`.
//	@Tags				Cluster
//	@Security			bearerAuth
//	@x-required-scope	"cluster:read"
//	@Produce			json
//	@Success			200	{object}	clusterCAJSON		"The cluster CA"
//	@Failure			401	{object}	apiError			"`unauthorized`: the bearer token is missing or unknown"
//	@Failure			403	{object}	apiError			"`forbidden`: the token does not grant the scope the route requires"
//	@Failure			404	{object}	apiError			"`notApplicable`: no host pins a root in the local topology"
//	@Failure			500	{object}	apiError			"`internal`: an unexpected server error"
//	@Failure			504	{object}	apiError			"`timeout`: the request timed out; retryable"
//	@Header				all	{string}	X-Request-Id		"A unique ID assigned to the request, also returned as requestId in error bodies and recorded in audit logs"
//	@Header				401	{string}	WWW-Authenticate	"Always Bearer realm="francis-management" when the token is missing or unknown"
//	@Router				/api/v1/cluster/ca [get]
func (s *Server) handleClusterCA(w http.ResponseWriter, r *http.Request) *apiError {
	ca, err := s.backend.ClusterCA(r.Context())
	if err != nil {
		return s.fail(r, "failed to read the cluster CA", err)
	}

	res := clusterCAJSON{
		Bundle: string(ca.Bundle),
		Roots:  make([]caRootJSON, len(ca.Roots)),
	}
	for i, root := range ca.Roots {
		res.Roots[i] = caRootJSON{
			Algorithm:   root.Algorithm,
			Fingerprint: root.Fingerprint,
			Primary:     root.Primary,
			Retired:     root.Retired,
			PEM:         string(root.PEM),
		}
	}

	writeJSON(w, http.StatusOK, res)
	return nil
}
