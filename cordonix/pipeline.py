"""Resilience pipeline orchestration composing multiple defensive barriers."""

from collections.abc import Callable
from functools import wraps
from typing import Any

from cordonix.circuit import CircuitBreaker
from cordonix.resilience import Bulkhead, RetryPolicy, TokenBucketLimiter


class ResiliencePipeline:
    """Composes rate limiting, bulkhead isolation, circuit breaking, and retries."""

    def __init__(
        self,
        name: str = "default_pipeline",
        circuit_breaker: CircuitBreaker | None = None,
        bulkhead: Bulkhead | None = None,
        limiter: TokenBucketLimiter | None = None,
        retry_policy: RetryPolicy | None = None,
    ) -> None:
        self.name = name
        self.circuit_breaker = circuit_breaker
        self.bulkhead = bulkhead
        self.limiter = limiter
        self.retry_policy = retry_policy

    def _execute_inner(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        # Check rate limiter
        if self.limiter is not None:
            self.limiter.acquire(1.0)

        # Acquire bulkhead slot
        if self.bulkhead is not None:
            with self.bulkhead:
                if self.circuit_breaker is not None:
                    return self.circuit_breaker.call(func, *args, **kwargs)
                return func(*args, **kwargs)
        else:
            if self.circuit_breaker is not None:
                return self.circuit_breaker.call(func, *args, **kwargs)
            return func(*args, **kwargs)

    def execute(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        if self.retry_policy is not None:
            return self.retry_policy.execute(self._execute_inner, func, *args, **kwargs)
        return self._execute_inner(func, *args, **kwargs)

    def wrap(self, func: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            return self.execute(func, *args, **kwargs)
        return wrapper

    def telemetry(self) -> dict[str, Any]:
        data: dict[str, Any] = {"name": self.name}
        if self.circuit_breaker is not None:
            data["circuit_breaker"] = self.circuit_breaker.metrics()
        if self.bulkhead is not None:
            data["bulkhead"] = self.bulkhead.metrics()
        if self.limiter is not None:
            data["limiter"] = self.limiter.metrics()
        return data
