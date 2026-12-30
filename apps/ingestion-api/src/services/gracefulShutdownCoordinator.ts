/**
 * Day 54: Graceful Shutdown, Drain Semantics, & Zero-Downtime Rollout Hooks
 * Coordinates ordered drain phases across ingestion polling, TimescaleDB flush,
 * WebSocket gateway timers, and columnar bridge credits on SIGTERM/SIGINT.
 *
 * Execution Order:
 *  1. Coordinator construction & hook registration (bootstrap)
 *  2. Readiness gate check (load balancer / K8s /readyz probe)
 *  3. Drain trigger (SIGTERM / SIGINT / rolling deploy hook)
 *  4. Phased flush, timer stop, & timeout-bounded wait (shutdown sequence)
 *  5. Final telemetry dump & process exit handoff (after hooks finish)
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

export interface ShutdownHook {
    readonly name: string;
    readonly phase: "stop_ingress" | "flush_storage" | "drain_bridge" | "close_resources";
    run(): Promise<void> | void;
}

export interface DrainSummary {
    startedAtUtc: string;
    durationMs: number;
    timedOut: boolean;
    completedHooks: string[];
    failedHooks: Array<{ name: string; error: string }>;
}

export class GracefulShutdownCoordinator {
    private acceptingTraffic = true;
    private drainPromise: Promise<DrainSummary> | null = null;
    private readonly hooks: ShutdownHook[] = [];

    // [1] Called once during service startup when wiring daemon, DB, WS, and bridge.
    // Why: Preserves deterministic teardown order regardless of registration order.
    constructor(private readonly drainDeadlineMs: number = 10_000) {}

    public registerHook(hook: ShutdownHook): void {
        this.hooks.push(hook);
    }

    // [2] Called by /readyz and load-balancer health checks.
    // Why: Immediately shifts new WS upgrades and webhook traffic to healthy replicas.
    public isReady(): boolean {
        return this.acceptingTraffic && this.drainPromise === null;
    }

    // [3] Called by OS signal handlers (SIGTERM, SIGINT) or admin drain endpoints.
    // Why: Deduplicates concurrent signals into one drain promise so hooks run once.
    public async drain(): Promise<DrainSummary> {
        if (this.drainPromise) {
            return this.drainPromise;
        }

        this.acceptingTraffic = false;
        this.drainPromise = this.executePhasedDrain();
        return this.drainPromise;
    }

    // [4] Internal phased runner called once per shutdown lifecycle.
    // Why: Stops ingress first, flushes/drains in-flight work under a hard deadline,
    //      and closes pools/sockets last.
    private async executePhasedDrain(): Promise<DrainSummary> {
        const startedAtMs = Date.now();
        const startedAtUtc = new Date(startedAtMs).toISOString();
        const completedHooks: string[] = [];
        const failedHooks: Array<{ name: string; error: string }> = [];
        let timedOut = false;

        const phaseOrder: ShutdownHook["phase"][] = [
            "stop_ingress",
            "flush_storage",
            "drain_bridge",
            "close_resources",
        ];

        const orderedHooks = [...this.hooks].sort(
            (a, b) => phaseOrder.indexOf(a.phase) - phaseOrder.indexOf(b.phase)
        );

        const runAll = async () => {
            for (const hook of orderedHooks) {
                try {
                    await hook.run();
                    completedHooks.push(hook.name);
                } catch (err) {
                    failedHooks.push({
                        name: hook.name,
                        error: err instanceof Error ? err.message : String(err),
                    });
                }
            }
        };

        await Promise.race([
            runAll(),
            new Promise<void>((resolve) => {
                setTimeout(() => {
                    timedOut = true;
                    resolve();
                }, this.drainDeadlineMs);
            }),
        ]);

        // [5] Returns structured drain report for final log/telemetry emission.
        return {
            startedAtUtc,
            durationMs: Date.now() - startedAtMs,
            timedOut,
            completedHooks,
            failedHooks,
        };
    }
}

// Called only when running this file directly as a standalone smoke test.
// Why: Verifies phased ordering, idempotent drain calls, and /readyz gating.
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        const order: string[] = [];
        const coordinator = new GracefulShutdownCoordinator(2_000);

        coordinator.registerHook({
            name: "db-pool",
            phase: "close_resources",
            run: async () => {
                order.push("close_resources:db-pool");
            },
        });
        coordinator.registerHook({
            name: "iso-poller",
            phase: "stop_ingress",
            run: () => {
                order.push("stop_ingress:iso-poller");
            },
        });
        coordinator.registerHook({
            name: "nodal-storage-flush",
            phase: "flush_storage",
            run: async () => {
                await new Promise((r) => setTimeout(r, 20));
                order.push("flush_storage:nodal-storage-flush");
            },
        });
        coordinator.registerHook({
            name: "arrow-bridge-credits",
            phase: "drain_bridge",
            run: async () => {
                await new Promise((r) => setTimeout(r, 10));
                order.push("drain_bridge:arrow-bridge-credits");
            },
        });

        console.log("[*] Ready before SIGTERM:", coordinator.isReady());
        const [s1, s2] = await Promise.all([coordinator.drain(), coordinator.drain()]);
        console.log("[*] Ready after SIGTERM:", coordinator.isReady());
        console.log("[*] Execution order:", order);
        console.log("[*] Same drain summary returned:", s1.startedAtUtc === s2.startedAtUtc, s1);
    })();
}
