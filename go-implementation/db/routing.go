package db

import (
	"container/list"
	"context"
	"math"
	"strings"
	"sync"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"github.com/jackc/pgx/v5"
)

// ReplicaEndpoint describes a read replica DatabaseEngine with routing weight, lag state, and optional AZ.
type ReplicaEndpoint struct {
	Name             string
	Engine           *DatabaseEngine
	Weight           int
	LagSeconds       float64
	Healthy          bool
	AvailabilityZone string
}

// Validate checks ReplicaEndpoint invariants.
func (r *ReplicaEndpoint) Validate() error {
	if r.Name == "" {
		return core.ConfigurationError("Replica name must be non-empty", nil)
	}
	if r.Weight == 0 {
		r.Weight = 1
	}
	if r.Weight < 1 {
		return core.ConfigurationError("Replica weight must be >= 1", map[string]any{"weight": r.Weight})
	}
	if math.IsNaN(r.LagSeconds) || math.IsInf(r.LagSeconds, 0) || r.LagSeconds < 0 {
		return core.ConfigurationError("Replica lag_seconds must be >= 0", map[string]any{"lag_seconds": r.LagSeconds})
	}
	return nil
}

type stickyEntry struct {
	key      string
	deadline float64
}

// ReadWriteRouter routes writes to primary and reads to healthy, low-lag replicas with sticky primary-after-write.
type ReadWriteRouter struct {
	primary       *DatabaseEngine
	replicas      []*ReplicaEndpoint
	maxLag        float64
	stickyWindow  float64
	maxStickyKeys int
	localAZ       string
	clock         core.Clock
	metrics       core.Metrics

	mu          sync.Mutex
	rrCursor    int
	stickyOrder *list.List
	stickyByKey map[string]*list.Element
}

// SetLocalAvailabilityZone configures the preferred local Availability Zone for read replica routing.
func (r *ReadWriteRouter) SetLocalAvailabilityZone(az string) {
	r.mu.Lock()
	r.localAZ = strings.TrimSpace(az)
	r.mu.Unlock()
}

// NewReadWriteRouter validates parameters and constructs a ReadWriteRouter.
func NewReadWriteRouter(
	primary *DatabaseEngine,
	replicas []*ReplicaEndpoint,
	maxReplicaLagSeconds *float64,
	stickyPrimarySeconds *float64,
	maxStickyKeys *int,
	clock core.Clock,
	metrics core.Metrics,
) (*ReadWriteRouter, error) {
	if primary == nil {
		return nil, core.ConfigurationError("Primary DatabaseEngine must be non-nil", nil)
	}
	maxLag := 2.0
	if maxReplicaLagSeconds != nil {
		maxLag = *maxReplicaLagSeconds
	}
	if math.IsNaN(maxLag) || math.IsInf(maxLag, 0) || maxLag < 0 {
		return nil, core.ConfigurationError("max_replica_lag_seconds must be >= 0", nil)
	}
	sticky := 2.0
	if stickyPrimarySeconds != nil {
		sticky = *stickyPrimarySeconds
	}
	if math.IsNaN(sticky) || math.IsInf(sticky, 0) || sticky < 0 {
		return nil, core.ConfigurationError("sticky_primary_seconds must be >= 0", nil)
	}
	maxKeys := 10_000
	if maxStickyKeys != nil {
		maxKeys = *maxStickyKeys
	}
	if maxKeys < 1 {
		return nil, core.ConfigurationError("max_sticky_keys must be >= 1", nil)
	}
	if clock == nil {
		clock = core.DefaultClock
	}
	if metrics == nil {
		metrics = core.DefaultNoopMetrics
	}

	copied := make([]*ReplicaEndpoint, len(replicas))
	for i, rep := range replicas {
		if err := rep.Validate(); err != nil {
			return nil, err
		}
		cp := *rep
		copied[i] = &cp
	}

	return &ReadWriteRouter{
		primary:       primary,
		replicas:      copied,
		maxLag:        maxLag,
		stickyWindow:  sticky,
		maxStickyKeys: maxKeys,
		clock:         clock,
		metrics:       metrics,
		stickyOrder:   list.New(),
		stickyByKey:   make(map[string]*list.Element),
	}, nil
}

// MarkWrite records primary stickiness for stickyKey after a committed write.
func (r *ReadWriteRouter) MarkWrite(stickyKey string) {
	if stickyKey == "" || r.stickyWindow <= 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.clock.Monotonic()
	deadline := now + r.stickyWindow
	if elem, ok := r.stickyByKey[stickyKey]; ok {
		elem.Value.(*stickyEntry).deadline = deadline
		r.stickyOrder.MoveToBack(elem)
	} else {
		entry := &stickyEntry{key: stickyKey, deadline: deadline}
		r.stickyByKey[stickyKey] = r.stickyOrder.PushBack(entry)
	}

	if len(r.stickyByKey) > r.maxStickyKeys {
		for elem := r.stickyOrder.Front(); elem != nil; {
			next := elem.Next()
			e := elem.Value.(*stickyEntry)
			if e.deadline <= now {
				r.stickyOrder.Remove(elem)
				delete(r.stickyByKey, e.key)
			}
			elem = next
		}
		for len(r.stickyByKey) > r.maxStickyKeys {
			oldest := r.stickyOrder.Front()
			if oldest == nil {
				break
			}
			e := oldest.Value.(*stickyEntry)
			r.stickyOrder.Remove(oldest)
			delete(r.stickyByKey, e.key)
		}
	}
}

func (r *ReadWriteRouter) isStickyPrimaryLocked(stickyKey string) bool {
	if stickyKey == "" {
		return false
	}
	elem, ok := r.stickyByKey[stickyKey]
	if !ok {
		return false
	}
	e := elem.Value.(*stickyEntry)
	if r.clock.Monotonic() >= e.deadline {
		r.stickyOrder.Remove(elem)
		delete(r.stickyByKey, stickyKey)
		return false
	}
	r.stickyOrder.MoveToBack(elem)
	return true
}

// ProbeReplicas probes every replica's health and optional replication lag.
func (r *ReadWriteRouter) ProbeReplicas(
	ctx context.Context,
	lagProbe func(context.Context, *DatabaseEngine) (float64, error),
) map[string]bool {
	r.mu.Lock()
	reps := append([]*ReplicaEndpoint(nil), r.replicas...)
	r.mu.Unlock()

	status := make(map[string]bool, len(reps))
	for _, rep := range reps {
		var lag float64
		var err error
		if lagProbe != nil {
			lag, err = lagProbe(ctx, rep.Engine)
		} else {
			err = rep.Engine.Ping(ctx)
		}
		r.mu.Lock()
		if err != nil {
			rep.Healthy = false
		} else {
			if lag < 0 {
				lag = 0
			}
			rep.LagSeconds = lag
			rep.Healthy = true
		}
		status[rep.Name] = rep.Healthy
		r.mu.Unlock()
	}
	return status
}

// SelectReadEngine chooses primary (sticky/fallback) or a healthy low-lag replica via weighted round-robin.
func (r *ReadWriteRouter) SelectReadEngine(stickyKey string) (string, *DatabaseEngine) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.isStickyPrimaryLocked(stickyKey) {
		r.metrics.Increment("db_route_total", 1, core.Tags{"target": "primary", "reason": "sticky"})
		return "primary", r.primary
	}

	var localEligible []*ReplicaEndpoint
	var remoteEligible []*ReplicaEndpoint
	for _, rep := range r.replicas {
		if rep.Healthy && rep.LagSeconds <= r.maxLag {
			target := &remoteEligible
			if r.localAZ != "" && strings.TrimSpace(rep.AvailabilityZone) == r.localAZ {
				target = &localEligible
			}
			for i := 0; i < rep.Weight; i++ {
				*target = append(*target, rep)
			}
		}
	}
	eligible := localEligible
	if len(eligible) == 0 {
		eligible = remoteEligible
	}
	if len(eligible) == 0 {
		r.metrics.Increment("db_route_total", 1, core.Tags{"target": "primary", "reason": "fallback"})
		return "primary", r.primary
	}

	chosen := eligible[r.rrCursor%len(eligible)]
	r.rrCursor = (r.rrCursor + 1) % len(eligible)
	r.metrics.Increment("db_route_total", 1, core.Tags{"target": chosen.Name, "reason": "replica"})
	return chosen.Name, chosen.Engine
}

// WriteSession runs a read-write transaction on primary and marks stickyKey upon clean commit.
func WriteSession[T any](
	ctx context.Context,
	r *ReadWriteRouter,
	isolation IsolationLevel,
	stickyKey string,
	fn func(context.Context, pgx.Tx) (T, error),
) (T, error) {
	r.metrics.Increment("db_route_total", 1, core.Tags{"target": "primary", "reason": "write"})
	res, err := SessionScope(ctx, r.primary, SessionOptions{IsolationLevel: isolation, ReadOnly: false}, fn)
	if err == nil && stickyKey != "" {
		r.MarkWrite(stickyKey)
	}
	return res, err
}

// ReadSession runs a read-only transaction on a selected replica or primary fallback.
func ReadSession[T any](
	ctx context.Context,
	r *ReadWriteRouter,
	stickyKey string,
	isolation IsolationLevel,
	fn func(context.Context, pgx.Tx) (T, error),
) (T, error) {
	_, eng := r.SelectReadEngine(stickyKey)
	return SessionScope(ctx, eng, SessionOptions{IsolationLevel: isolation, ReadOnly: true}, fn)
}
