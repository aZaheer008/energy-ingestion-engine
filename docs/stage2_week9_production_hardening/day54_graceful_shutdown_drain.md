# Day 54 - Graceful Shutdown, Drain Semantics, and Zero-Downtime Rollout Hooks

## Project overview

This exercise introduces a shutdown coordinator for the real-time ingestion service. `GracefulShutdownCoordinator` moves readiness to false, coalesces duplicate signal drains, runs teardown hooks in a fixed phase order, and returns a structured result before a hard deadline.

The goal is to stop new traffic without immediately terminating active work, then flush storage and bridge work before closing resources.

## What we added to the code

The coordinator starts with traffic acceptance enabled. `isReady()` returns true only while accepting traffic and no drain promise exists.

`drain()` sets accepting traffic to false immediately. It creates one shared drain promise and returns that same promise for concurrent duplicate signals. A second SIGTERM or SIGINT therefore does not start a second hook sequence.

Shutdown hooks register a name, one of four phases, and an asynchronous or synchronous run function. The phases are `stop_ingress`, `flush_storage`, `drain_bridge`, and `close_resources`.

The phase runner sorts hooks by the fixed phase order, independent of registration order. Ingress stopping occurs first, storage flush follows, bridge drain comes next, and resource closure happens last. Hooks within the same phase retain their registration order through the stable JavaScript sort behavior.

Each hook is awaited. A failed hook is recorded in the failed-hook list and the runner continues to the next hook. Successful hook names are collected in the completed-hook list.

The full hook sequence races against a timeout promise. The configured deadline is a hard return boundary for `drain()`. The summary reports start UTC time, elapsed duration, timeout state, completed hooks, and failed hooks.

The standalone demo registers hooks in reverse phase order, calls `drain()` twice concurrently, and prints readiness, execution order, and the shared summary behavior.

## Practical note

The timeout race stops waiting for the hook sequence, but it does not cancel a hook that is already running. A slow database or transport hook can continue in the background after `drain()` returns timed out.

The coordinator therefore needs cancellation-aware hooks for a true hard deadline. A hook should accept or use an AbortSignal, deadline timestamp, or transport-specific cancel method when it must stop work rather than merely stop awaiting it.

The coordinator does not itself stop pollers, close WebSockets, flush TimescaleDB, drain bridge credits, or close pools. It only executes registered hooks. Missing or incomplete hook registration leaves the service with no guaranteed shutdown behavior.

Readiness gating prevents new traffic only if the load balancer or `/readyz` probe observes the coordinator state. Existing WebSocket streams and active HTTP requests are not automatically closed when `acceptingTraffic` becomes false.

The timeout summary reports hooks that completed before the deadline. Hooks that continue after timeout are not listed as failed or completed, so a final process exit may need to force termination after the deadline.

## Interview takeaway

I would mark a replica unready before stopping ingress, so load balancers move new traffic to healthy replicas while the current process drains active work.

I would execute shutdown hooks in fixed phases: stop ingress, flush storage, drain bridge or replay work, then close resources. Registration order should not determine operational safety.

I would make duplicate signals idempotent by sharing one drain promise. A hard deadline should be observable in the summary, and cancellation-aware hooks should stop long-running work rather than continuing after the process is expected to exit.

For production, I would add AbortSignal cancellation, process exit handoff, active connection draining, load-balancer readiness integration, force-exit escalation, and tests for timeout, hook failure, duplicate signals, and in-flight request completion.
