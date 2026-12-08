package internal

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"slices"
	"time"
	"uuid"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/clusterstate"
	"github.com/italypaleale/francis/internal/ref"
)

func (p *Provider) RegisterHost(ctx context.Context, req components.RegisterHostReq) (components.RegisterHostRes, error) {
	// If the host wants to reattach to an existing registration, take the dedicated path
	if req.ExistingHostID != "" {
		return p.reattachHost(ctx, req)
	}

	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	changes := NewChanges()
	defer changes.Release()

	now := p.Clock.Now()
	nowMs := now.UnixMilli()

	p.Mu.RLock()
	// Check if there's already a healthy host at this address before staging writes
	// Unhealthy hosts at the same address are cleaned up below, so they don't block registration
	alreadyRegistered := false
	existingHostID, ok := p.HostsByAddress[req.Address]
	if ok {
		existingHost, ok2 := p.Hosts[existingHostID]
		if ok2 && p.IsHostHealthy(existingHost) {
			alreadyRegistered = true
		}
	}

	// Enforce cluster admission (exclusive-access lease, host limit, and limit agreement) before adding the host
	// This reads the cluster state atomically with the host count under the same lock
	clusterClaim, admissionErr := p.checkClusterAdmission(nowMs)
	if admissionErr == nil {
		admissionErr = p.checkFeatureLevel(req.FeatureLevel)
	}

	var (
		cleanupApply   func()
		joinTokenApply func()
		joinTokenErr   error
	)
	if admissionErr == nil && !alreadyRegistered {
		joinTokenApply, joinTokenErr = p.stageConsumeJoinToken(req.JoinToken, req.JoinTokenExpiresAt, now, changes)
		if joinTokenErr == nil {
			// Clean up unhealthy hosts only once admission and token checks pass
			cleanupApply = p.CleanupUnhealthyHosts(changes)
		}
	}
	p.Mu.RUnlock()

	// A failed admission, address conflict, or replayed join token returns before anything is applied
	if admissionErr != nil {
		return components.RegisterHostRes{}, admissionErr
	}
	if alreadyRegistered {
		return components.RegisterHostRes{}, components.ErrHostAlreadyRegistered
	}
	if joinTokenErr != nil {
		return components.RegisterHostRes{}, joinTokenErr
	}

	// Generate a new host ID
	hostID := uuid.NewV7().String()

	// Create the host
	h := &Host{
		ID:              hostID,
		Address:         req.Address,
		LastHealthCheck: now,
		SessionID:       req.SessionID,
		RuntimeID:       req.RuntimeID,
		FeatureLevel:    req.FeatureLevel.Normalize(),
	}
	changes.Hosts.Set = append(changes.Hosts.Set, HostChange{Key: hostID, Value: h})

	// Build actor types
	hats := buildHostActorTypes(hostID, req.ActorTypes, changes)

	err := p.persistThenApply(ctx, &p.Mu, changes, func() {
		cleanupApply()
		joinTokenApply()
		p.Hosts[hostID] = h
		p.HostsByAddress[req.Address] = hostID
		if hats != nil {
			p.HostActorTypes[hostID] = hats
		}
		if clusterClaim != nil {
			p.Cluster = *clusterClaim
		}
	})
	if err != nil {
		return components.RegisterHostRes{}, err
	}

	// Recompute the feature floor after registering the host
	floor, err := p.raiseFeatureFloorLocked(ctx)
	if err != nil {
		return components.RegisterHostRes{}, err
	}

	return components.RegisterHostRes{HostID: hostID, FeatureFloor: floor}, nil
}

// reattachHost reattaches a reconnecting host to its existing registration, identified by req.ExistingHostID
// It refreshes the registration in place only while its health record is still live, so a host that reconnects quickly (e.g. after a runtime failover) keeps its identity and its actors
// A registration whose health record has expired is not reclaimable: the cluster has already written that host off and may have placed its actors elsewhere, so it is cleaned up like any other dead host and the caller is given a brand-new registration, whose Reattached of false tells it to drop everything it was still holding
// A brand-new registration is also created when the previous one no longer exists at all
func (p *Provider) reattachHost(ctx context.Context, req components.RegisterHostReq) (components.RegisterHostRes, error) {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	changes := NewChanges()
	defer changes.Release()

	now := p.Clock.Now()
	nowMs := now.UnixMilli()

	p.Mu.RLock()
	existing, exists := p.Hosts[req.ExistingHostID]

	// An expired registration cannot be reclaimed, so treat it as absent and let the cleanup below remove it
	// The host then registers afresh and learns from Reattached that it must drop the actors it was still holding
	if exists && !p.IsHostHealthy(existing) {
		existing = nil
		exists = false
	}

	// A live reattach checks only the exclusive-access lease, whereas falling back to a fresh registration enforces full cluster admission
	var (
		leaseLive    bool
		clusterClaim *clusterstate.State
		admissionErr error
	)
	if exists {
		leaseLive = p.Cluster.LeaseLive(nowMs)
	} else {
		clusterClaim, admissionErr = p.checkClusterAdmission(nowMs)
	}

	// Detect an address conflict with a different, healthy host
	// Unhealthy hosts at the same address are cleaned up below, so they do not block reattachment
	conflict := false
	otherID, ok := p.HostsByAddress[req.Address]
	if ok && otherID != req.ExistingHostID {
		other, ok2 := p.Hosts[otherID]
		if ok2 && p.IsHostHealthy(other) {
			conflict = true
		}
	}

	var (
		joinTokenApply func()
		joinTokenErr   error
	)
	if !leaseLive && admissionErr == nil && !conflict {
		joinTokenApply, joinTokenErr = p.stageConsumeJoinToken(req.JoinToken, req.JoinTokenExpiresAt, now, changes)
	}

	// Plan cleanup of unhealthy hosts, including the registration being reattached to when it has gone stale
	var (
		cleanupHostIDs     []string
		cleanupAddresses   []string
		cleanupActors      []ActorKey
		clearCleanupLeases = func() {}
		updatedHost        *Host
		oldAddress         string
		newHats            []*HostActorType
	)
	if !leaseLive && admissionErr == nil && !conflict && joinTokenErr == nil {
		for id, h := range p.Hosts {
			if (exists && id == req.ExistingHostID) || p.IsHostHealthy(h) {
				continue
			}

			cleanupHostIDs = append(cleanupHostIDs, id)
			cleanupAddresses = append(cleanupAddresses, h.Address)
			changes.Hosts.Delete = append(changes.Hosts.Delete, id)

			for _, hat := range p.HostActorTypes[id] {
				changes.HostActorTypes.Delete = append(changes.HostActorTypes.Delete, HostActorTypeKey{
					HostID:    hat.HostID,
					ActorType: hat.ActorType,
				})
			}

			for key, actor := range p.ActiveActors {
				if actor.HostID != id {
					continue
				}
				cleanupActors = append(cleanupActors, key)
				changes.ActiveActors.Delete = append(changes.ActiveActors.Delete, key)
			}
		}

		clearCleanupLeases = p.stageClearActorAlarmLeases(cleanupActors, nil, changes)

		// Build the reattach changes while still holding the read lock
		if exists {
			oldAddress = existing.Address
			updatedHost = existing.Clone()
			updatedHost.Address = req.Address
			updatedHost.LastHealthCheck = now

			// Hand the registration to the new session, which starts out not draining like a brand-new registration
			updatedHost.SessionID = req.SessionID
			updatedHost.RuntimeID = req.RuntimeID
			updatedHost.Draining = false
			updatedHost.DrainToken = ""
			updatedHost.FeatureLevel = req.FeatureLevel.Normalize()
			changes.Hosts.Set = append(changes.Hosts.Set, HostChange{Key: req.ExistingHostID, Value: updatedHost})

			// Replace the supported actor types and drop placements of removed types
			for _, hat := range p.HostActorTypes[req.ExistingHostID] {
				changes.HostActorTypes.Delete = append(changes.HostActorTypes.Delete, HostActorTypeKey{
					HostID:    hat.HostID,
					ActorType: hat.ActorType,
				})
			}
			newHats = buildHostActorTypes(req.ExistingHostID, req.ActorTypes, changes)

			supported := make(map[string]struct{}, len(req.ActorTypes))
			for _, at := range req.ActorTypes {
				supported[at.ActorType] = struct{}{}
			}
			for key, aa := range p.ActiveActors {
				if aa.HostID != req.ExistingHostID {
					continue
				}

				_, ok := supported[aa.ActorType]
				if !ok {
					cleanupActors = append(cleanupActors, key)
					changes.ActiveActors.Delete = append(changes.ActiveActors.Delete, key)
				}
			}

			clearCleanupLeases = p.stageClearActorAlarmLeases(cleanupActors, nil, changes)
		}
	}
	p.Mu.RUnlock()

	if leaseLive {
		return components.RegisterHostRes{}, components.ErrClusterLocked
	}
	if admissionErr != nil {
		return components.RegisterHostRes{}, admissionErr
	}

	p.Mu.RLock()
	levelErr := p.checkFeatureLevel(req.FeatureLevel)
	p.Mu.RUnlock()
	if levelErr != nil {
		return components.RegisterHostRes{}, levelErr
	}

	if conflict {
		return components.RegisterHostRes{}, components.ErrHostAlreadyRegistered
	}

	if joinTokenErr != nil {
		return components.RegisterHostRes{}, joinTokenErr
	}

	applyCleanup := func() {
		for i, id := range cleanupHostIDs {
			delete(p.Hosts, id)
			delete(p.HostsByAddress, cleanupAddresses[i])
			delete(p.HostActorTypes, id)
		}

		for _, key := range cleanupActors {
			delete(p.ActiveActors, key)
		}
		clearCleanupLeases()
		joinTokenApply()
	}

	// Reattach to the existing registration
	if exists {
		err := p.persistThenApply(ctx, &p.Mu, changes, func() {
			applyCleanup()

			if oldAddress != req.Address {
				delete(p.HostsByAddress, oldAddress)
			}

			p.Hosts[req.ExistingHostID] = updatedHost
			p.HostsByAddress[req.Address] = req.ExistingHostID

			if len(newHats) > 0 {
				p.HostActorTypes[req.ExistingHostID] = newHats
			} else {
				delete(p.HostActorTypes, req.ExistingHostID)
			}
		})
		if err != nil {
			return components.RegisterHostRes{}, err
		}

		floor, err := p.raiseFeatureFloorLocked(ctx)
		if err != nil {
			return components.RegisterHostRes{}, err
		}
		return components.RegisterHostRes{HostID: req.ExistingHostID, Reattached: true, FeatureFloor: floor}, nil
	}

	// The existing registration was not found: create a new one with a fresh host ID
	hostID := uuid.NewV7().String()

	h := &Host{
		ID:              hostID,
		Address:         req.Address,
		LastHealthCheck: p.Clock.Now(),
		SessionID:       req.SessionID,
		RuntimeID:       req.RuntimeID,
		FeatureLevel:    req.FeatureLevel.Normalize(),
	}
	changes.Hosts.Set = append(changes.Hosts.Set, HostChange{Key: hostID, Value: h})
	freshHats := buildHostActorTypes(hostID, req.ActorTypes, changes)

	err := p.persistThenApply(ctx, &p.Mu, changes, func() {
		applyCleanup()

		p.Hosts[hostID] = h
		p.HostsByAddress[req.Address] = hostID

		if len(freshHats) > 0 {
			p.HostActorTypes[hostID] = freshHats
		}
		if clusterClaim != nil {
			p.Cluster = *clusterClaim
		}
	})
	if err != nil {
		return components.RegisterHostRes{}, err
	}

	floor, err := p.raiseFeatureFloorLocked(ctx)
	if err != nil {
		return components.RegisterHostRes{}, err
	}

	return components.RegisterHostRes{HostID: hostID, Reattached: false, FeatureFloor: floor}, nil
}

// stageConsumeJoinToken prunes expired join tokens and stages consumption of joinToken when non-empty
// Must be called while holding at least a read lock on Mu, and the returned apply function must run under the Mu write lock
func (p *Provider) stageConsumeJoinToken(joinToken string, expiresAt, now time.Time, changes *Changes) (func(), error) {
	if joinToken == "" {
		return func() {}, nil
	}

	nowUTC := now.UTC()
	var expiredTokens []string
	for tok, exp := range p.ConsumedJoinTokens {
		if exp.Before(nowUTC) {
			expiredTokens = append(expiredTokens, tok)
		}
	}

	existingExp, exists := p.ConsumedJoinTokens[joinToken]
	if exists && !existingExp.Before(nowUTC) {
		return nil, components.ErrJoinTokenAlreadyConsumed
	}

	expUTC := expiresAt.UTC()
	for _, tok := range expiredTokens {
		if tok != joinToken {
			changes.ConsumedJoinTokens.Delete = append(changes.ConsumedJoinTokens.Delete, tok)
		}
	}
	changes.ConsumedJoinTokens.Set = append(changes.ConsumedJoinTokens.Set, ConsumedJoinTokenChange{
		Token:     joinToken,
		ExpiresAt: expUTC,
	})

	return func() {
		for _, tok := range expiredTokens {
			delete(p.ConsumedJoinTokens, tok)
		}
		p.ConsumedJoinTokens[joinToken] = expUTC
	}, nil
}

// buildHostActorTypes constructs HostActorType entries for the given host and records them as upserts in changes
func buildHostActorTypes(hostID string, actorTypes []components.ActorHostType, changes *Changes) []*HostActorType {
	if len(actorTypes) == 0 {
		return nil
	}

	hats := make([]*HostActorType, len(actorTypes))
	for i, at := range actorTypes {
		hat := NewHostActorType(hostID, at)
		hats[i] = hat
		changes.HostActorTypes.Set = append(changes.HostActorTypes.Set, hat)
	}
	return hats
}

func (p *Provider) UpdateActorHost(ctx context.Context, hostID string, req components.UpdateActorHostReq) (components.UpdateActorHostRes, error) {
	var res components.UpdateActorHostRes

	// Nothing to update
	if !req.UpdateLastHealthCheck && req.ActorTypes == nil && !req.Draining {
		return res, nil
	}

	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	changes := NewChanges()
	defer changes.Release()

	nowMs := p.Clock.Now().UnixMilli()

	p.Mu.RLock()
	h, ok := p.Hosts[hostID]
	healthy := ok && p.IsHostHealthy(h)
	superseded := healthy && req.SessionID != "" && h.SessionID != req.SessionID

	// A live exclusive-access lease blocks the health-check update, which is how a locked cluster evicts running hosts: the failed health check surfaces as ErrHostUnregistered and the host shuts down
	leaseBlocksHealthCheck := req.UpdateLastHealthCheck && p.Cluster.LeaseLive(nowMs)

	var (
		updatedHost        *Host
		newHats            []*HostActorType
		evictedActors      []ActorKey
		clearEvictedLeases = func() {}
	)
	// A retry does not need another write when the last committed health check is already fresh enough
	// Keeping this behavior uniform lets callers use the same retry contract with every provider
	// A retry that changes the level always writes, so the floor is recomputed even if the earlier attempt committed without getting that far
	healthCheckFresh := req.Retry &&
		req.FeatureLevel <= 0 &&
		req.UpdateLastHealthCheck &&
		req.ActorTypes == nil &&
		!req.Draining &&
		healthy &&
		!superseded &&
		p.Clock.Since(h.LastHealthCheck) <= p.Cfg.HealthCheckPolicy().Budget()

	if healthy && !superseded && !leaseBlocksHealthCheck {
		// Update last health check if requested
		// We clone the host instead of mutating it in place, so nothing changes in memory until the change has been persisted
		if req.UpdateLastHealthCheck || req.Draining {
			updatedHost = h.Clone()
			if req.UpdateLastHealthCheck {
				updatedHost.LastHealthCheck = p.Clock.Now()

				// Hosts report their feature level with their health checks, and a zero level keeps the recorded one
				if req.FeatureLevel > 0 {
					updatedHost.FeatureLevel = req.FeatureLevel.Normalize()
				}
			}

			// The draining flag is only ever set here, and reset when the host registers or reattaches again
			if req.Draining {
				updatedHost.Draining = true
				updatedHost.DrainToken = ""
			}
			changes.Hosts.Set = append(changes.Hosts.Set, HostChange{Key: hostID, Value: updatedHost})
		}

		// Update actor types if provided (non-nil)
		// A nil list means "do not update", while an empty, non-nil list removes all actor types
		if req.ActorTypes != nil {
			for _, hat := range p.HostActorTypes[hostID] {
				changes.HostActorTypes.Delete = append(changes.HostActorTypes.Delete, HostActorTypeKey{
					HostID:    hat.HostID,
					ActorType: hat.ActorType,
				})
			}

			newHats = make([]*HostActorType, len(req.ActorTypes))
			supported := make(map[string]struct{}, len(req.ActorTypes))
			for i, at := range req.ActorTypes {
				hat := NewHostActorType(hostID, at)
				newHats[i] = hat
				changes.HostActorTypes.Set = append(changes.HostActorTypes.Set, hat)
				supported[at.ActorType] = struct{}{}
			}
			for key, aa := range p.ActiveActors {
				if aa.HostID != hostID {
					continue
				}

				_, ok := supported[aa.ActorType]
				if !ok {
					evictedActors = append(evictedActors, key)
					changes.ActiveActors.Delete = append(changes.ActiveActors.Delete, key)
				}
			}

			clearEvictedLeases = p.stageClearActorAlarmLeases(evictedActors, nil, changes)
		}
	}
	p.Mu.RUnlock()

	if superseded {
		return res, components.ErrHostSuperseded
	} else if !healthy || leaseBlocksHealthCheck {
		// Host doesn't exist, exists but is un-healthy, or is being evicted by a live exclusive-access lease
		return res, components.ErrHostUnregistered
	}

	// A recent committed health check makes another write unnecessary
	if !healthCheckFresh {
		err := p.persistThenApply(ctx, &p.Mu, changes, func() {
			if updatedHost != nil {
				p.Hosts[hostID] = updatedHost
			}
			if req.ActorTypes != nil {
				p.HostActorTypes[hostID] = newHats
				for _, key := range evictedActors {
					delete(p.ActiveActors, key)
				}
				clearEvictedLeases()
			}
		})
		if err != nil {
			return res, err
		}
	}
	if !req.UpdateLastHealthCheck {
		return res, nil
	}

	// Recompute when the host's level changed, an earlier persist failed, or a pending raise has settled
	// Crashed members whose leases expire without unregistering are not polled here: they hold the stored floor until a member joins, unregisters, or reports a higher level
	if req.FeatureLevel > 0 || p.floorDirty.Load() || p.featureFloorDue() {
		_, err := p.raiseFeatureFloorLocked(ctx)
		if err != nil {
			p.Log.WarnContext(ctx, "Failed to recompute the cluster feature floor after a host health check", slog.Any("error", err))
		}
	}

	// Return the floor when the caller asked for it
	if req.ReturnFeatureFloor {
		p.Mu.RLock()
		res.FeatureFloor = p.currentFeatureFloor()
		p.Mu.RUnlock()
	}
	return res, nil
}

func (p *Provider) UnregisterHost(ctx context.Context, hostID string, opts components.UnregisterHostOpts) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	changes := NewChanges()
	defer changes.Release()

	p.Mu.RLock()
	h, ok := p.Hosts[hostID]
	var (
		address      string
		wasHealthy   bool
		deleteActors []ActorKey
	)
	// A registration now owned by a different session is left in place
	superseded := ok && opts.SessionID != "" && h.SessionID != opts.SessionID
	if ok && !superseded {
		address = h.Address
		wasHealthy = p.IsHostHealthy(h)

		changes.Hosts.Delete = append(changes.Hosts.Delete, hostID)

		for _, hat := range p.HostActorTypes[hostID] {
			changes.HostActorTypes.Delete = append(changes.HostActorTypes.Delete, HostActorTypeKey{
				HostID:    hat.HostID,
				ActorType: hat.ActorType,
			})
		}

		for key, actor := range p.ActiveActors {
			if actor.HostID != hostID {
				continue
			}
			deleteActors = append(deleteActors, key)
			changes.ActiveActors.Delete = append(changes.ActiveActors.Delete, key)
		}
	}
	clearLeasesApply := p.stageClearActorAlarmLeases(deleteActors, nil, changes)
	p.Mu.RUnlock()

	switch {
	case !ok:
		return components.ErrHostUnregistered
	case superseded:
		return components.ErrHostSuperseded
	}

	err := p.persistThenApply(ctx, &p.Mu, changes, func() {
		delete(p.Hosts, hostID)
		delete(p.HostsByAddress, address)
		delete(p.HostActorTypes, hostID)
		for _, key := range deleteActors {
			delete(p.ActiveActors, key)
		}
		clearLeasesApply()
	})
	if err != nil {
		return err
	}

	// Recompute the cluster feature floor now that the host has been removed
	_, err = p.raiseFeatureFloorLocked(ctx)
	if err != nil {
		p.Log.WarnContext(ctx, "Failed to recompute the cluster feature floor after unregistering a host", slog.Any("error", err))
	}

	// If the host was unhealthy, we still cleaned it up, but we report it as unregistered
	if !wasHealthy {
		return components.ErrHostUnregistered
	}

	return nil
}

// ListHosts returns all hosts that are currently registered and healthy
func (p *Provider) ListHosts(ctx context.Context) ([]components.HostInfo, error) {
	// A read lock is enough because we only take a snapshot of the in-memory host map
	p.Mu.RLock()
	defer p.Mu.RUnlock()

	// Collect every healthy host, skipping those whose health check has expired but that have not been garbage-collected yet
	hosts := make([]components.HostInfo, 0, len(p.Hosts))
	for _, h := range p.Hosts {
		if !p.IsHostHealthy(h) {
			continue
		}
		hosts = append(hosts, components.HostInfo{
			HostID:          h.ID,
			Address:         h.Address,
			LastHealthCheck: h.LastHealthCheck,
			FeatureLevel:    h.FeatureLevel.Normalize(),
		})
	}

	return hosts, nil
}

func (p *Provider) LookupActor(ctx context.Context, r ref.ActorRef, opts components.LookupActorOpts) (components.LookupActorRes, error) {
	key := NewActorKey(r.ActorType, r.ActorID)

	// If we only want actors that are already active, use a simpler path
	if opts.ActiveOnly {
		return p.lookupActiveActor(r, opts.Hosts)
	}

	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	changes := NewChanges()
	defer changes.Release()

	p.Mu.RLock()
	var (
		existingRes      components.LookupActorRes
		haveExisting     bool
		restricted       bool // actor is active on a healthy host that's not allowed
		host             *Host
		idleTimeout      time.Duration
		clearLeasesApply = func() {}
	)

	// Check if the actor is already active on a healthy host
	actor, ok := p.ActiveActors[key]
	if ok {
		h, ok := p.Hosts[actor.HostID]
		if ok && p.IsHostHealthy(h) {
			if len(opts.Hosts) > 0 && !slices.Contains(opts.Hosts, actor.HostID) {
				restricted = true
			} else {
				existingRes = components.LookupActorRes{
					HostID:      actor.HostID,
					Address:     h.Address,
					IdleTimeout: actor.IdleTimeout,
				}
				haveExisting = true
			}
		}
	}

	// If not active on a healthy host, find a host with capacity to activate it on
	if !haveExisting && !restricted {
		host, idleTimeout = p.findHostWithCapacity(r.ActorType, opts.Hosts)
		if host != nil && ok && actor.HostID != host.ID {
			clearLeasesApply = p.stageClearActorAlarmLeases([]ActorKey{key}, nil, changes)
		}
	}
	p.Mu.RUnlock()

	switch {
	case restricted:
		return components.LookupActorRes{}, components.ErrNoHost
	case haveExisting:
		return existingRes, nil
	case host == nil:
		return components.LookupActorRes{}, components.ErrNoHost
	}

	// Activate the actor on the selected host
	newActor := &ActiveActor{
		ActorType:   r.ActorType,
		ActorID:     r.ActorID,
		HostID:      host.ID,
		IdleTimeout: idleTimeout,
		Activation:  p.Clock.Now(),
	}

	changes.ActiveActors.Set = append(changes.ActiveActors.Set, ActiveActorChange{Key: key, Value: newActor})

	err := p.persistThenApply(ctx, &p.Mu, changes, func() {
		p.ActiveActors[key] = newActor
		clearLeasesApply()
	})
	if err != nil {
		return components.LookupActorRes{}, err
	}

	return components.LookupActorRes{
		HostID:      host.ID,
		Address:     host.Address,
		IdleTimeout: idleTimeout,
	}, nil
}

func (p *Provider) lookupActiveActor(r ref.ActorRef, hosts []string) (components.LookupActorRes, error) {
	key := NewActorKey(r.ActorType, r.ActorID)

	p.Mu.RLock()
	defer p.Mu.RUnlock()

	actor, ok := p.ActiveActors[key]
	if !ok {
		return components.LookupActorRes{}, components.ErrNoActor
	}

	h, ok := p.Hosts[actor.HostID]
	if !ok || !p.IsHostHealthy(h) {
		return components.LookupActorRes{}, components.ErrNoActor
	}

	// Check host restrictions
	if len(hosts) > 0 && !slices.Contains(hosts, actor.HostID) {
		return components.LookupActorRes{}, components.ErrNoActor
	}

	return components.LookupActorRes{
		HostID:      actor.HostID,
		Address:     h.Address,
		IdleTimeout: actor.IdleTimeout,
	}, nil
}

// findHostWithCapacity finds a healthy host that can host an actor of the given type
// Must be called while holding at least a read lock on Mu
func (p *Provider) findHostWithCapacity(actorType string, allowedHosts []string) (*Host, time.Duration) {
	type candidate struct {
		host        *Host
		idleTimeout time.Duration
	}

	candidates := make([]candidate, 0, len(p.HostActorTypes))

	for hostID, actorTypes := range p.HostActorTypes {
		// Check if this host supports the actor type
		var hat *HostActorType
		for _, at := range actorTypes {
			if at.ActorType == actorType {
				hat = at
				break
			}
		}

		if hat == nil {
			continue
		}

		// A draining host keeps the actors it already has, but never receives a new one
		h, ok := p.Hosts[hostID]
		if !ok || !p.IsHostHealthy(h) || h.Draining {
			continue
		}

		// Check if this host is in the allowed list (if specified)
		if len(allowedHosts) > 0 && !slices.Contains(allowedHosts, hostID) {
			continue
		}

		// Check capacity
		if hat.ConcurrencyLimit > 0 {
			currentCount := p.CountActiveActorsOnHost(hostID, actorType)
			if currentCount >= int(hat.ConcurrencyLimit) {
				continue
			}
		}

		candidates = append(candidates, candidate{host: h, idleTimeout: hat.IdleTimeout})
	}

	if len(candidates) == 0 {
		return nil, 0
	}

	// Pick a random host
	// #nosec G404
	idx := rand.IntN(len(candidates))
	return candidates[idx].host, candidates[idx].idleTimeout
}

func (p *Provider) RemoveActor(ctx context.Context, r ref.ActorRef, opts components.RemoveActorOpts) error {
	key := NewActorKey(r.ActorType, r.ActorID)

	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	changes := NewChanges()
	defer changes.Release()

	p.Mu.RLock()

	act, ok := p.ActiveActors[key]
	if ok && opts.HostID != "" && act.HostID != opts.HostID {
		ok = false
	}

	var clearLeasesApply func()
	if ok {
		changes.ActiveActors.Delete = append(changes.ActiveActors.Delete, key)
		clearLeasesApply = p.stageClearActorAlarmLeases([]ActorKey{key}, nil, changes)
	}
	p.Mu.RUnlock()

	if !ok {
		return components.ErrNoActor
	}

	return p.persistThenApply(ctx, &p.Mu, changes, func() {
		delete(p.ActiveActors, key)
		clearLeasesApply()
	})
}
