# ReadWriteRouter Specification

## Purpose
Route write transactions to the primary database and read-only queries to healthy, low-lag read replicas with bounded sticky-primary-after-write consistency.

## Configuration & Validation
- `primary`: Required primary engine/session factory.
- `replicas`: Sequence of `ReplicaEndpoint(name, target, weight >= 1, lag_seconds >= 0, healthy, availability_zone?)`.
- `max_replica_lag_seconds >= 0` (default `2.0`).
- `sticky_primary_seconds >= 0` (default `2.0`).
- `max_sticky_keys >= 1` (default `10000`).
- `local_availability_zone`: Optional caller Availability Zone for zonal read locality.

## Routing Rules
1. **Writes (`write_session`):** Always route to `primary` (`db_route_total{target="primary",reason="write"}`). Record `mark_write(sticky_key)` **only after clean commit** when `sticky_key` is non-empty.
2. **Sticky reads:** If `sticky_key` is present in the bounded LRU map and `clock.monotonic() < deadline`, refresh LRU recency and route to `primary` (`reason="sticky"`). Evict expired entries first when exceeding `max_sticky_keys`, then LRU-evict oldest keys.
3. **AZ-local preference & replica selection:** Filter replicas where `healthy == true && lag_seconds <= max_replica_lag_seconds`. When `local_availability_zone` is set and at least one eligible replica matches `availability_zone == local_availability_zone`, restrict weighted round-robin selection to those local-AZ replicas; otherwise select from all eligible remote-AZ replicas (`reason="replica"`).
4. **Graceful fallback:** If no replica is healthy and within lag SLA, fall back cleanly to `primary` (`reason="fallback"`).
5. **Probing (`probe_replicas`):** Probe each replica (`SELECT 1` or custom `lag_probe`), updating `healthy` and `lag_seconds` without failing the probe sweep on individual replica errors.
