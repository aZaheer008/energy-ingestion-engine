# Day 58 - Active-Active Ingestion Failover, Fencing Tokens, and Split-Brain Prevention

## Project overview

This exercise adds a regional failover guard for active-active ingestion. `ActiveActiveFailoverGuard` tracks lease ownership, monotonic fencing tokens, peer promotion epochs, and stale-write rejection.

The goal is to prevent a deposed regional writer from committing data or publishing backplane updates after another region has promoted.

## What we added to the code

The guard is constructed for a region and node ID with a configurable lease TTL. It starts with no lease and a highest-seen fencing token of zero.

`acquireOrRenewLease()` grants ownership when no current lease exists or the current owner is not this node. It calculates the next token as the maximum of the local high-water token plus one, an optional candidate token, and the current lease token plus one.

If this node already owns a lease and renews before expiry, it extends the lease expiry without increasing the fencing token. This keeps a stable writer identity during normal renewal.

`validateWriteFence()` checks a proposed write token before a TimescaleDB upsert or backplane publish. A token below the highest-seen token is rejected as stale. An expired or missing lease is rejected. A current lease owned by another node is rejected.

If the proposed token is above the local high-water token, the guard advances its high-water token before allowing the write. The allowed decision returns the validated fencing token.

`observePeerFenceToken()` records a higher peer promotion epoch. When the peer token exceeds the local current lease token, the local lease is cleared so this node immediately steps down.

The status method reports region, node ID, highest token, promotion count, rejected zombie-write count, active lease state, and current lease details.

The standalone demo acquires a lease, validates its token, observes a peer promotion to a higher epoch, and confirms that the old primary write is rejected.

## Practical note

The guard is an in-process lease and fencing state machine. It does not implement a distributed lease store, consensus, or atomic compare-and-set ownership. A real active-active deployment needs a shared coordination service or database transaction that makes promotion and fencing durable across regions.

The current candidate-token path accepts a caller-supplied token. A production implementation should obtain candidate epochs from a trusted shared coordination source rather than allowing an untrusted regional process to choose an arbitrary high value.

The guard validates a write token locally, but the TimescaleDB table or backplane transport must also enforce the token. A local check alone cannot stop a zombie process that bypasses the guard or a stale process that writes directly to storage.

The lease TTL is a liveness bound, not proof of ownership. Network partitions can create two regions that believe they own the same workload. Fencing tokens must be enforced at the storage or publish boundary to reject the older epoch.

The peer observation method trusts a reported token. A production control channel should authenticate peer reports and verify that a higher epoch came from a valid promotion authority.

## Interview takeaway

I would use monotonic fencing tokens when active-active regions can both attempt writes after a partition. A lease grants a temporary ownership window, while the fencing token gives storage or the backplane a durable way to reject older writers.

I would renew a lease without changing the token for the same owner, but promote to a new higher token when ownership changes. A peer promotion should immediately advance the local high-water token and clear or invalidate the old local lease.

In production, I would store leases and fencing epochs in a consensus-backed coordination service, enforce the token in database or broker operations, authenticate peer promotion reports, and monitor rejected zombie writes. The local guard is useful for learning and process-level behavior, but it is not a complete split-brain prevention system.
