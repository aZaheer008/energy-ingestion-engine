# Day 32 - Asynchronous Polling, Rate Limiting, and Circuit Breakers

## Project overview

This exercise adds fault tolerance around real-time market API calls. External ISO services can become slow or unavailable, and repeatedly sending the same requests during an outage can exhaust local resources and worsen upstream degradation.

The circuit breaker in this exercise protects the application by controlling whether an outbound operation is allowed to run. It moves between closed, open, and half-open states based on failures and successful recovery probes.

## What we added to the code

The `CircuitBreaker` starts in the closed state, which allows normal API calls. It records consecutive failures and opens the circuit once the configured failure threshold is reached. The demo uses a threshold of two failures.

While the circuit is open, it rejects requests without executing the upstream action. This fail-fast behavior prevents additional requests from consuming threads or connection capacity during an outage. After the configured cooldown period, the next request moves the circuit to half-open and sends it as a recovery probe.

Successful probes are counted in the half-open state. Once the configured success threshold is reached, the circuit closes again and normal traffic can resume. A failure while half-open immediately returns the circuit to open and starts a new cooldown period.

The breaker also resets the failure and success counters when appropriate. Resetting the success count when reopening the circuit prevents old half-open probes from carrying into a later recovery cycle.

The demo includes a simulated unstable API call and a command-line sequence that produces failures, opens the breaker, waits through the cooldown, and tests successful recovery. It includes a 500 ms delay between the post-cooldown demonstration calls.

## Practical note

The circuit breaker is an in-process state machine. It is suitable for a single application instance, but breakers in separate instances do not automatically share failure or recovery state. A distributed deployment would need a shared coordination approach or independently applied instance-level policies.

The code does not currently implement a token bucket, despite rate limiting being part of the broader Day 32 architecture. A separate limiter would control outbound request throughput and help avoid upstream HTTP 429 responses. Circuit breaking and rate limiting solve different problems: rate limiting controls request volume, while circuit breaking stops calls after upstream failures.

The half-open implementation also needs careful concurrency handling in a production system. If many callers are allowed through as soon as the cooldown expires, they may create a recovery burst. Limiting half-open probes to one or a small, controlled number of requests would make recovery safer.

## Interview takeaway

I would place a circuit breaker around unstable external services and configure it with a failure threshold, a cooldown period, and a recovery success threshold. I would keep the normal state open to traffic, reject calls immediately while open, and allow only controlled probe requests after cooldown.

I would add rate limiting separately to smooth outbound traffic and respect provider limits. Together, these controls reduce cascading failures, protect local resources, and give upstream systems time to recover. For a production deployment, I would also consider shared breaker state, probe concurrency limits, metric collection, and alerting on state transitions.
