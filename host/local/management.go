package local

import (
	"cmp"
	"context"
	"crypto/tls"
	"log/slog"
	"runtime/debug"
	"strings"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/buildinfo"
	"github.com/italypaleale/francis/internal/management"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/protocol"
)

// ManagementOptions configures the management API served by a local host
type ManagementOptions struct {
	// Bind is the TCP address the management API listens on, which defaults to 127.0.0.1:7401
	// The default only accepts connections from the same machine, since an embedded host has no container boundary around it
	Bind string
	// ReadOnlyTokens are bearer tokens that receive every scope except those ending in ":manage"
	// Each token must be at least 32 characters long
	ReadOnlyTokens []string
	// ManagementTokens are bearer tokens that receive every scope
	// Each token must be at least 32 characters long
	ManagementTokens []string
	// TLSConfig optionally serves the management API over HTTPS
	TLSConfig *tls.Config
	// AllowedOrigins lists the browser origins that may call the API, such as a dashboard served by the runtime's "dashboard" command
	// Each is a scheme, host, and optional port, such as "http://localhost:7402", or "*" for any origin
	AllowedOrigins []string
}

// WithManagementAPI enables the management REST API on this host
// Any host of the cluster that enables it can inspect and manage every other host, through their peer servers
func WithManagementAPI(opts ManagementOptions) HostOption {
	return func(o *newHostOptions) { o.Management = &opts }
}

// newManagementServer returns the management API server for the host
func (h *Host) newManagementServer(opts ManagementOptions, log *slog.Logger) (*management.Server, error) {
	cfg := management.Config{
		Bind:             cmp.Or(opts.Bind, management.DefaultBind),
		ReadOnlyTokens:   opts.ReadOnlyTokens,
		ManagementTokens: opts.ManagementTokens,
		TLSConfig:        opts.TLSConfig,
		AllowedOrigins:   opts.AllowedOrigins,
	}

	// The app is built without the build-time variables of the runtime binary, so the API reports the version of the Francis module instead
	info, ok := debug.ReadBuildInfo()
	if ok {
		cfg.Version = moduleVersion(info)
	}

	return management.NewServer(management.ServerOptions{
		Config:  cfg,
		Backend: &managementBackend{h: h},
		Logger:  log,
	})
}

// francisModule is the path of the Francis module, which the app depends on
const francisModule = "github.com/italypaleale/francis"

// moduleVersion returns the version of the Francis module the app was built with, such as 1.2.3, in the format of the runtime binary's versions
func moduleVersion(info *debug.BuildInfo) string {
	for _, dep := range info.Deps {
		if dep.Path != francisModule {
			continue
		}

		version := dep.Version
		if dep.Replace != nil {
			version = dep.Replace.Version
		}
		if version == "" || version == "(devel)" {
			break
		}

		return strings.TrimPrefix(version, "v")
	}

	return buildinfo.AppVersion
}

// managementBackend implements management.Backend for a local host
// Every host is reached through its own peer server, and requests for this host are handled in-process
type managementBackend struct {
	h *Host
}

func (b *managementBackend) Topology() management.Topology {
	return management.TopologyLocal
}

func (b *managementBackend) Provider() components.ActorProvider {
	return b.h.actorProvider
}

func (b *managementBackend) HostReachability(_ context.Context, hosts []components.HostDetails) map[string]management.HostReachability {
	// Every registered host serves its own peer server, so it is reachable as long as it is registered
	res := make(map[string]management.HostReachability, len(hosts))
	for _, h := range hosts {
		res[h.HostID] = management.HostReachability{Reachable: true}
	}
	return res
}

func (b *managementBackend) HostSnapshot(ctx context.Context, host components.HostDetails, req protocol.HostSnapshotRequest) (protocol.HostSnapshotResponse, error) {
	res, err := b.h.managementSnapshot(ctx, host.HostID, host.Address, req)
	return res, management.FromProtocolError(err)
}

func (b *managementBackend) DrainHost(ctx context.Context, host components.HostDetails, req protocol.HostDrainRequest) (protocol.HostDrainResponse, error) {
	res, err := b.h.managementDrain(ctx, host.HostID, host.Address, req)
	return res, management.FromProtocolError(err)
}

func (b *managementBackend) DeactivateActor(ctx context.Context, host components.HostDetails, actorType string, actorID string) (bool, error) {
	notActive, err := b.h.managementDeactivate(ctx, host.HostID, host.Address, actorType, actorID)
	return notActive, management.FromProtocolError(err)
}

func (b *managementBackend) DispatchJob(ctx context.Context, aRef ref.AlarmRef, req components.SetAlarmReq) (bool, error) {
	_, created, err := b.h.storeJob(ctx, aRef, req)
	return created, err
}

func (b *managementBackend) Runtimes(context.Context) ([]management.RuntimeStatus, error) {
	return nil, management.ErrNotApplicable
}

// ClusterCA is not applicable in the local topology, where hosts derive the roots from the runtime PSKs and no host pins one
func (b *managementBackend) ClusterCA(context.Context) (management.ClusterCA, error) {
	return management.ClusterCA{}, management.ErrNotApplicable
}
