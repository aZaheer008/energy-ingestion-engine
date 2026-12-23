/**
 * Day 32: Asynchronous Polling, Rate Limiting, & Circuit Breakers
 * Implements a production-grade Circuit Breaker pattern for ISO API telemetry ingestion.
 */

import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

export enum CircuitState {
    CLOSED = "CLOSED",
    OPEN = "OPEN",
    HALF_OPEN = "HALF_OPEN"
}

export class CircuitBreaker {
    private state: CircuitState = CircuitState.CLOSED;
    private failureCount: number = 0;
    private successCount: number = 0;
    private nextAttempt: number = Date.now();

    constructor(
        private failureThreshold: number = 3,
        private successThreshold: number = 2,
        private cooldownTimeMs: number = 5000
    ) {}

    public async execute<T>(action: () => Promise<T>): Promise<T> {
        if (this.state === CircuitState.OPEN) {
            if (Date.now() >= this.nextAttempt) {
                console.log("[~] Circuit Breaker: Cooldown elapsed. Transitioning to HALF-OPEN.");
                this.state = CircuitState.HALF_OPEN;
            } else {
                throw new Error("[X] Circuit Breaker is OPEN. Request blocked instantly (Fail-Fast).");
            }
        }

        try {
            const result = await action();
            this.handleSuccess();
            return result;
        } catch (error) {
            this.handleFailure();
            throw error;
        }
    }

    private handleSuccess(): void {
        this.failureCount = 0;
        if (this.state === CircuitState.HALF_OPEN) {
            this.successCount++;
            console.log(`[+] Circuit Breaker: Half-open probe succeeded (${this.successCount}/${this.successThreshold}).`);
            if (this.successCount >= this.successThreshold) {
                this.state = CircuitState.CLOSED;
                this.successCount = 0;
                console.log("[+] Circuit Breaker: State fully restored to CLOSED.");
            }
        }
    }

    private handleFailure(): void {
        this.failureCount++;
        console.warn(`[!] Circuit Breaker: Failure recorded (${this.failureCount}/${this.failureThreshold}).`);
        
        if (this.state === CircuitState.HALF_OPEN || this.failureCount >= this.failureThreshold) {
            this.state = CircuitState.OPEN;
            this.successCount = 0;
            this.nextAttempt = Date.now() + this.cooldownTimeMs;
            console.error(`[X] Circuit Breaker tripped OPEN! Blocking requests for ${this.cooldownTimeMs}ms.`);
        }
    }

    public getState(): CircuitState {
        return this.state;
    }
}

// Execution test harness
const isDirectExecution =
    process.argv[1] !== undefined &&
    import.meta.url === pathToFileURL(resolve(process.argv[1])).href;

if (isDirectExecution) {
    (async () => {
        console.log("=".repeat(70));
        console.log(" ⚡ HOUSTON TRADING INFRASTRUCTURE: CIRCUIT BREAKER DEMO");
        console.log("=".repeat(70));

        const breaker = new CircuitBreaker(2, 2, 3000);
        
        const unstableApiCall = async (shouldFail: boolean) => {
            if (shouldFail) throw new Error("Upstream 503 Service Unavailable");
            return "Telemetry Data Received Successfully";
        };

        // Simulate traffic sequence
        for (let i = 1; i <= 5; i++) {
            console.log(`\n--- Poll Request #${i} ---`);
            try {
                // Simulate failures on requests 1 and 2, recovery on subsequent calls
                const fail = i <= 2; 
                const res = await breaker.execute(() => unstableApiCall(fail));
                console.log(`-> Result: ${res}`);
            } catch (err: any) {
                console.error(`-> Blocked/Error: ${err.message}`);
            }
            // Wait 1 second between polls
            await new Promise(resolve => setTimeout(resolve, 1000));
        }

        // Wait for cooldown to test half-open recovery
        console.log("\n[*] Waiting 4 seconds for circuit breaker cooldown window...");
        await new Promise(resolve => setTimeout(resolve, 4000));

        for (let i = 6; i <= 8; i++) {
            console.log(`\n--- Post-Cooldown Poll Request #${i} ---`);
            try {
                const res = await breaker.execute(() => unstableApiCall(false));
                console.log(`-> Result: ${res}`);
            } catch (err: any) {
                console.error(`-> Blocked/Error: ${err.message}`);
            }
            await new Promise(resolve => setTimeout(resolve, 500));
        }
    })();
}
