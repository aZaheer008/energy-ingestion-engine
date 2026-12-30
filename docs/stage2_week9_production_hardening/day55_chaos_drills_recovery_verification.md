# Day 55 - Chaos Drills, Fault Injection, and Automated Recovery Verification

## Project overview

This exercise adds a deterministic chaos drill runner for the real-time ingestion and compute bridge. `GridChaosDrillRunner` executes three local fault scenarios: a transient RPC timeout with partial rejection, an event-time lag SLO breach, and a graceful shutdown under a deadline.

The goal is to turn recovery claims into repeatable pass/fail checks instead of relying on informal operational observations.

## What we added to the code

The runner constructs a sample tick batch containing positive and negative LMP values. Its suite executes scenarios sequentially and returns an overall pass flag, scenario count, and individual scenario results.

The transient RPC scenario injects a first `DEADLINE_EXCEEDED` failure and succeeds on the second attempt. The worker then accepts one tick and rejects one tick. The scenario checks that the transport was called twice, the accepted count is one, and the DLQ log contains one quarantined key.

This scenario verifies retry recovery and batch conservation. The accepted count plus quarantined count should match the input batch size, while the retry count and ACK details show whether the dispatcher recovered correctly.

The lag SLO scenario creates a telemetry recorder with a sixty-second event-lag limit. It records an ingest flush with a 145-second lag and evaluates SLOs. The scenario passes only when the result is unhealthy and contains an explicit event-time lag breach.

The shutdown scenario creates a coordinator with a 1.5-second deadline and registers hooks in reverse phase order. It verifies that readiness becomes false, the drain completes before timeout, no hook fails, and execution order is stop ingress, storage flush, then resource close.

The standalone demo runs the complete suite and prints a CI-style JSON report.

## Practical note

The runner performs deterministic in-process fault injection. It does not terminate containers, sever network links, kill Redis or PostgreSQL, or simulate a multi-node distributed outage. Those infrastructure failures require a separate chaos platform or controlled staging environment.

The transient scenario uses a mock transport and an actual dispatcher/bridge composition. It proves local retry and quarantine control flow, but it does not validate a real gRPC deadline, HTTP/2 stream behavior, or a Python/Rust worker.

The lag scenario verifies SLO evaluation, but it does not prove that a real upstream tick timestamp is current or that clock synchronization is reliable. A production monitor must calculate event lag from validated source timestamps and synchronized UTC clocks.

The shutdown scenario verifies hook phase order and deadline completion with short local hooks. It does not prove that real database, WebSocket, poller, or bridge hooks cancel work after a deadline.

Scenario exceptions are converted into failed scenario results instead of aborting the suite. This makes CI reporting more complete, but it also means a scenario name may be generic when the exception occurs before its own invariant can be reported.

## Interview takeaway

I would run chaos drills against deterministic boundaries before introducing infrastructure-level fault injection. A local scenario can prove retry, ACK, quarantine, lag, and shutdown control flow without risking production services.

I would define conservation invariants. Accepted plus quarantined ticks should account for the input batch, and a retry should not create duplicate side effects.

I would treat SLO violation detection as a recovery check. An HTTP health endpoint can remain green while event-time lag grows, so readiness and alerting should use market freshness.

For production, I would add real network and process faults, distributed replica failures, database and Redis outages, backplane redelivery, worker restart, clock skew, and staged rollback. I would also record scenario artifacts, run drills repeatedly, and require a cleanup/restore step after every chaos experiment.
