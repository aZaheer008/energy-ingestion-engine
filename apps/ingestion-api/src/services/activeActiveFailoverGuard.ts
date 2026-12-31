/**
 * Day 58: Active-Active Ingestion Failover, Fencing Tokens, & Split-Brain Prevention
 * Coordinates regional lease ownership, monotonic fencing tokens, and stale-epoch
 * rejection across ingestion flush and backplane fan-out boundaries.
 *
 * Execution Order:
 *  1. Guard construction (region bootstrap)
 *  2. Lease acquisition / renewal (heartbeat timer)
 *  3. Fencing token validation (pre-upsert / pre-publish gate)
 *  4. Standby failover promotion (after lease expiry)
 *  5. Failover telemetry & audit snapshot (/healthz / incident review)
 */

export interface LeaseState {
    region: string;
    ownerNodeId: string;
    fencingToken: number;
    expiresAtEpochMs: number;
}

export type FenceDecision =
    | { allowed: true; fencingToken: number }
    | { allowed: false; reason: "STALE_FENCING_TOKEN" | "LEASE_EXPIRED" | "NOT_LEASE_OWNER"; highestToken: number };

export class ActiveActiveFailoverGuard {
    private highestSeenToken = 0;
    private currentLease: LeaseState | null = null;
    private rejectedZombieWrites = 0;
    private promotions = 0;

    // [1] Called once during regional service startup.
    // Why: Binds this replica to its home region and lease TTL budget.
    constructor(
        private readonly region: string,
        private readonly nodeId: string,
        private readonly leaseTtlMs: number = 15_000
    ) {}

    // [2] Called on startup and periodically by the lease-renewal loop.
    // Why: Grants or extends ownership with a strictly monotonic fencing token.
    public acquireOrRenewLease(nowEpochMs: number = Date.now(), candidateToken?: number): LeaseState {
        if (this.currentLease && this.currentLease.ownerNodeId === this.nodeId && nowEpochMs < this.currentLease.expiresAtEpochMs) {
            this.currentLease = {
                ...this.currentLease,
                expiresAtEpochMs: nowEpochMs + this.leaseTtlMs,
            };
            return this.currentLease;
        }

        const nextToken = Math.max(
            this.highestSeenToken + 1,
            candidateToken ?? 0,
            (this.currentLease?.fencingToken ?? 0) + 1
        );

        this.highestSeenToken = nextToken;
        this.promotions++;
        this.currentLease = {
            region: this.region,
            ownerNodeId: this.nodeId,
            fencingToken: nextToken,
            expiresAtEpochMs: nowEpochMs + this.leaseTtlMs,
        };

        return this.currentLease;
    }

    // [3] Called right before `NodalLmpStorageSubsystem.persistDaemonBatch()` or
    // `GridFeedGateway.broadcastCommittedTicks()`.
    // Why: Blocks deposed/zombie writers carrying stale tokens or expired leases.
    public validateWriteFence(fencingToken: number, nowEpochMs: number = Date.now()): FenceDecision {
        if (fencingToken < this.highestSeenToken) {
            this.rejectedZombieWrites++;
            return {
                allowed: false,
                reason: "STALE_FENCING_TOKEN",
                highestToken: this.highestSeenToken,
            };
        }

        if (!this.currentLease || nowEpochMs >= this.currentLease.expiresAtEpochMs) {
            this.rejectedZombieWrites++;
            return {
                allowed: false,
                reason: "LEASE_EXPIRED",
                highestToken: this.highestSeenToken,
            };
        }

        if (this.currentLease.ownerNodeId !== this.nodeId) {
            this.rejectedZombieWrites++;
            return {
                allowed: false,
                reason: "NOT_LEASE_OWNER",
                highestToken: this.highestSeenToken,
            };
        }

        if (fencingToken > this.highestSeenToken) {
            this.highestSeenToken = fencingToken;
        }

        return { allowed: true, fencingToken };
    }

    // [4] Called when a peer region reports a higher epoch token over control/backplane.
    // Why: Advances the local high-water fence so this node immediately steps down.
    public observePeerFenceToken(peerToken: number): void {
        if (peerToken > this.highestSeenToken) {
            this.highestSeenToken = peerToken;
            if (this.currentLease && this.currentLease.fencingToken < peerToken) {
                this.currentLease = null;
            }
        }
    }

    // [5] Called by ops dashboards, readiness checks, or failover postmortems.
    // Why: Exposes active lease epoch, promotions, and rejected split-brain attempts.
    public getStatus(nowEpochMs: number = Date.now()) {
        return {
            region: this.region,
            nodeId: this.nodeId,
            highestSeenToken: this.highestSeenToken,
            promotions: this.promotions,
            rejectedZombieWrites: this.rejectedZombieWrites,
            hasActiveLease: Boolean(this.currentLease && nowEpochMs < this.currentLease.expiresAtEpochMs),
            lease: this.currentLease,
        };
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies lease promotion, stale-token rejection, and peer step-down.
if (require.main === module) {
    const t0 = 1_767_225_600_000;
    const primary = new ActiveActiveFailoverGuard("us-east-1", "ingest-east-1", 10_000);
    const lease1 = primary.acquireOrRenewLease(t0);

    console.log("[*] Initial fence check:", primary.validateWriteFence(lease1.fencingToken, t0 + 1_000));

    // Simulate standby promotion in another region advancing epoch to 2.
    primary.observePeerFenceToken(lease1.fencingToken + 1);
    console.log("[*] Stale primary write after failover:", primary.validateWriteFence(lease1.fencingToken, t0 + 2_000));
    console.log("[*] Status:", primary.getStatus(t0 + 2_000));
}
