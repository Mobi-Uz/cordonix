# Cordonix

> Defensive resilience, circuit breaker, and bulkhead isolation engine for Python 3.12.

`cordonix` is a zero-dependency, production-grade resilience library designed to safeguard Python applications from cascading failures, resource exhaustion, and unresponsive upstream dependencies. Built strictly on the Python 3.12 standard library, `cordonix` combines four defensive patterns into a modular and composable architecture:

1. **Circuit Breaker** (`CircuitBreaker`): Monitors failure rates, fast-fails during outages, and conducts safe half-open probes to verify downstream recovery.
2. **Bulkhead Partitioning** (`Bulkhead`): Isolates execution pools and bounds concurrent work to prevent a degraded component from consuming all runtime threads.
3. **Token Bucket Rate Limiter** (`TokenBucketLimiter`): Controls burst and sustained throughput rates without external infrastructure like Redis.
4. **Adaptive Retry Governor** (`RetryPolicy`): Implements exponential backoff, jitter, and selective failure predicates.
5. **Resilience Pipeline** (`ResiliencePipeline`): Composes all four layers into a unified protective envelope for function calls and API clients.

---

## Key Highlights

- **Zero External Dependencies**: Powered purely by standard library synchronization primitives (`threading.RLock`, `threading.Condition`), `dataclasses`, and `enum.StrEnum`.
- **Pluggable Clocks**: Clock injection for deterministic, instant unit testing without flaky sleeps.
- **Telemetry Ready**: Every component emits detailed health metrics snapshots and state inspection.
- **Versatile API**: Usable via functional execution, context managers (`with breaker:`), or decorators (`@pipeline.wrap`).

---

## Quick Start

### 1. Circuit Breaker

```python
from cordonix import CircuitBreaker, CircuitBreakerOpenError

breaker = CircuitBreaker(
    name="payment_gateway",
    failure_threshold=3,
    recovery_timeout=15.0,
    half_open_max_trials=2,
)

try:
    with breaker:
        response = external_service_call()
except CircuitBreakerOpenError as err:
    print(f"Service temporarily unavailable. Retry after {err.retry_after:.1f}s")
```

### 2. Bulkhead Partitioning

```python
from cordonix import Bulkhead, BulkheadFullError

bulkhead = Bulkhead(
    name="image_processor",
    max_concurrent=5,
    max_queue=10,
)

try:
    result = bulkhead.call(process_image, image_bytes)
except BulkheadFullError:
    print("Too many active requests; rejecting load defensively.")
```

### 3. Integrated Pipeline

```python
from cordonix import (
    ResiliencePipeline,
    CircuitBreaker,
    Bulkhead,
    TokenBucketLimiter,
    RetryPolicy,
)

pipeline = ResiliencePipeline(
    circuit_breaker=CircuitBreaker(name="api_cb", failure_threshold=3, recovery_timeout=10.0),
    bulkhead=Bulkhead(name="api_bh", max_concurrent=8, max_queue=4),
    limiter=TokenBucketLimiter(name="api_rl", rate=50.0, capacity=100.0),
    retry_policy=RetryPolicy(max_attempts=3, initial_delay=0.1, backoff_multiplier=2.0),
)

@pipeline.wrap
def query_upstream(record_id: str) -> dict:
    return client.fetch(record_id)

# Inspect live telemetry
stats = pipeline.telemetry()
print(stats["circuit_breaker"]["state"])  # "CLOSED"
```

---

## Running Tests

```bash
python -m unittest discover -v
```
