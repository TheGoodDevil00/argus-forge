# SingleFlight Specification

## Purpose
Coalesce concurrent identical work by `key` so cache stampedes or duplicate lookups execute once while isolating individual caller timeouts.

## Rules & Invariants
1. Empty `key` MUST fail with `ConfigurationError`.
2. **First caller (leader):**
   - Creates an in-flight entry under `key`, increments `single_flight_leaders_total` (`tags={"group": name}`), and spawns/runs the leader task.
   - **Deadline isolation:** The leader executes with the caller's `correlation_id` **without** the caller's short request deadline/cancellation token, so Caller 1 timing out does not poison Follower 2.
3. **Coalesced callers (followers):**
   - Increment `single_flight_coalesced_total` (`tags={"group": name}`) and await the shared leader result (`shared = true` when `total_callers > 1`).
   - Canceling one follower MUST NOT cancel the leader if other waiters remain.
4. **Orphan cancellation:**
   - Decrement `waiters` when each caller finishes or cancels.
   - Only when `waiters == 0` (every caller abandoned the flight), evict `key` and cancel the leader task to avoid wasted downstream I/O.
5. **Eviction:** Evict `key` immediately when the leader completes so subsequent requests start a fresh flight.
