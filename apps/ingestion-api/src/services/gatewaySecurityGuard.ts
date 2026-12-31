/**
 * Day 56: Security, Auth, Replay Protection, & Operational Runbooks
 * Enforces scoped topic ACLs, max frame byte limits, clock-skewed replay/nonce
 * checks, and audit counters for `GridFeedGateway` and `CrossRuntimeRiskBridge`.
 *
 * Execution Order:
 *  1. Guard construction (gateway / bridge bootstrap)
 *  2. Session claim registration (WS upgrade / mTLS auth)
 *  3. Frame size & topic ACL verification (on SUBSCRIBE / RESUME)
 *  4. Replay / nonce window check (on bridge batch / control replay)
 *  5. Security audit summary (ops / incident reporting)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

export interface ClientAuthPrincipal {
    clientId: string;
    desk: string;
    allowedTopics: string[]; // e.g. ["ERCOT:HB_HOUSTON", "ISO:PJM"] or ["*"]
    expiresAtEpochMs: number;
}

export interface ReplayCheckInput {
    nonce: string;
    issuedAtEpochMs: number;
    nowEpochMs?: number;
}

export type GuardDecision =
    | { allowed: true }
    | { allowed: false; code: "UNAUTHENTICATED" | "EXPIRED" | "PAYLOAD_TOO_LARGE" | "FORBIDDEN_TOPIC" | "REPLAY_DETECTED"; reason: string };

export class GatewaySecurityGuard {
    private readonly principals = new Map<string, ClientAuthPrincipal>();
    private readonly seenNonces = new Map<string, number>(); // nonce -> expiresAtEpochMs
    private readonly rejectionCounts = new Map<string, number>();

    // [1] Called once during gateway startup.
    // Why: Sets hard byte limits, clock-skew tolerance, and nonce-cache bounds.
    constructor(
        private readonly maxControlFrameBytes: number = 16_384,
        private readonly maxReplaySkewMs: number = 60_000,
        private readonly maxNonceCacheSize: number = 10_000
    ) {}

    // [2] Called after token/mTLS verification succeeds on WebSocket upgrade.
    // Why: Binds the socket to explicit desk topic entitlements and token expiry.
    public registerPrincipal(principal: ClientAuthPrincipal): void {
        this.principals.set(principal.clientId, principal);
    }

    public revokePrincipal(clientId: string): void {
        this.principals.delete(clientId);
    }

    // [3] Called before parsing or executing SUBSCRIBE / RESUME control messages.
    // Why: Fails closed on oversized payloads, expired tokens, and unauthorized topics.
    public authorizeTopics(
        clientId: string,
        rawFrame: string,
        requestedTopics: string[],
        nowEpochMs: number = Date.now()
    ): GuardDecision {
        const byteLength = Buffer.byteLength(rawFrame, "utf8");
        if (byteLength > this.maxControlFrameBytes) {
            return this.deny("PAYLOAD_TOO_LARGE", `Frame ${byteLength}B exceeds ${this.maxControlFrameBytes}B`);
        }

        const principal = this.principals.get(clientId);
        if (!principal) {
            return this.deny("UNAUTHENTICATED", `No active principal for client ${clientId}`);
        }

        if (nowEpochMs >= principal.expiresAtEpochMs) {
            return this.deny("EXPIRED", `Token expired for client ${clientId}`);
        }

        if (principal.allowedTopics.includes("*")) {
            return { allowed: true };
        }

        for (const topic of requestedTopics) {
            const permitted = principal.allowedTopics.some((allowed) => {
                if (allowed === topic) return true;
                if (allowed.endsWith(":*")) {
                    const prefix = allowed.slice(0, -1);
                    return topic.startsWith(prefix);
                }
                return false;
            });

            if (!permitted) {
                return this.deny("FORBIDDEN_TOPIC", `Client ${clientId} lacks ACL for ${topic}`);
            }
        }

        return { allowed: true };
    }

    // [4] Called on signed bridge dispatches or privileged RESUME/replay requests.
    // Why: Rejects stale timestamps outside skew and duplicate nonces within the window.
    public verifyReplayWindow(input: ReplayCheckInput): GuardDecision {
        const now = input.nowEpochMs ?? Date.now();
        this.evictExpiredNonces(now);

        if (Math.abs(now - input.issuedAtEpochMs) > this.maxReplaySkewMs) {
            return this.deny("REPLAY_DETECTED", `Timestamp skew outside ${this.maxReplaySkewMs}ms window`);
        }

        if (this.seenNonces.has(input.nonce)) {
            return this.deny("REPLAY_DETECTED", `Duplicate nonce ${input.nonce}`);
        }

        if (this.seenNonces.size >= this.maxNonceCacheSize) {
            const oldest = this.seenNonces.keys().next().value;
            if (oldest !== undefined) this.seenNonces.delete(oldest);
        }

        this.seenNonces.set(input.nonce, now + this.maxReplaySkewMs);
        return { allowed: true };
    }

    // [5] Called by security/ops dashboards or incident runbook exporters.
    // Why: Surfaces auth failures, ACL denials, and replay attempts by reason code.
    public getAuditSummary() {
        return {
            activePrincipals: this.principals.size,
            trackedNonces: this.seenNonces.size,
            rejections: Object.fromEntries(this.rejectionCounts.entries()),
        };
    }

    private deny(
        code: Extract<GuardDecision, { allowed: false }>["code"],
        reason: string
    ): GuardDecision {
        this.rejectionCounts.set(code, (this.rejectionCounts.get(code) ?? 0) + 1);
        return { allowed: false, code, reason };
    }

    private evictExpiredNonces(nowEpochMs: number): void {
        for (const [nonce, expiresAt] of this.seenNonces.entries()) {
            if (expiresAt <= nowEpochMs) {
                this.seenNonces.delete(nonce);
            }
        }
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies wildcard/prefix ACL checks, payload limits, and nonce replay blocks.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    const now = 1_767_140_000_000;
    const guard = new GatewaySecurityGuard(1024, 30_000, 100);

    guard.registerPrincipal({
        clientId: "desk-ercot-1",
        desk: "texas-power",
        allowedTopics: ["ERCOT:*"],
        expiresAtEpochMs: now + 3_600_000,
    });

    console.log("[*] Allowed ERCOT topic:", guard.authorizeTopics("desk-ercot-1", "{}", ["ERCOT:HB_HOUSTON"], now));
    console.log("[*] Denied PJM topic:", guard.authorizeTopics("desk-ercot-1", "{}", ["PJM:WEST"], now));
    console.log("[*] Nonce 1st use:", guard.verifyReplayWindow({ nonce: "n-1", issuedAtEpochMs: now, nowEpochMs: now }));
    console.log("[*] Nonce replay:", guard.verifyReplayWindow({ nonce: "n-1", issuedAtEpochMs: now, nowEpochMs: now + 1_000 }));
    console.log("[*] Audit summary:", guard.getAuditSummary());
}
