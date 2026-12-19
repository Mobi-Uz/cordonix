"""Resilience patterns: Bulkhead partition, Token Bucket limiter, and Retry policy."""

from collections.abc import Callable
from functools import wraps
import math
import threading
import time
from typing import Any


class BulkheadFullError(RuntimeError):
    """Raised when the bulkhead capacity and queue are fully saturated."""

    def __init__(self, name: str, active: int, max_concurrent: int, queue_depth: int):
        self.name = name
        self.active = active
        self.max_concurrent = max_concurrent
        self.queue_depth = queue_depth
        super().__init__(
            f"Bulkhead '{name}' saturated: {active}/{max_concurrent} active, queue {queue_depth}."
        )


class Bulkhead:
    """Bounds concurrent executions and queues excess requests up to a safe limit."""

    def __init__(
        self,
        name: str = "default",
        max_concurrent: int = 10,
        max_queue: int = 0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent must be >= 1")
        if max_queue < 0:
            raise ValueError("max_queue must be >= 0")

        self.name = name
        self.max_concurrent = max_concurrent
        self.max_queue = max_queue
        self._clock = clock

        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._active = 0
        self._queued = 0
        self._total_accepted = 0
        self._total_rejected = 0

    def acquire(self, timeout: float = 0.0) -> bool:
        deadline = self._clock() + max(0.0, timeout)
        with self._cond:
            while self._active >= self.max_concurrent:
                if self._queued >= self.max_queue:
                    self._total_rejected += 1
                    raise BulkheadFullError(
                        self.name, self._active, self.max_concurrent, self._queued
                    )

                if timeout <= 0.0:
                    self._total_rejected += 1
                    raise BulkheadFullError(
                        self.name, self._active, self.max_concurrent, self._queued
                    )

                remaining = deadline - self._clock()
                if remaining <= 0.0:
                    self._total_rejected += 1
                    raise BulkheadFullError(
                        self.name, self._active, self.max_concurrent, self._queued
                    )

                self._queued += 1
                try:
                    self._cond.wait(timeout=remaining)
                finally:
                    self._queued -= 1

            self._active += 1
            self._total_accepted += 1
            return True

    def release(self) -> None:
        with self._cond:
            if self._active > 0:
                self._active -= 1
                self._cond.notify()

    def call(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        self.acquire()
        try:
            return func(*args, **kwargs)
        finally:
            self.release()

    def wrap(self, func: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            return self.call(func, *args, **kwargs)
        return wrapper

    def __enter__(self) -> "Bulkhead":
        self.acquire()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        self.release()
        return False

    def metrics(self) -> dict[str, Any]:
        with self._lock:
            return {
                "name": self.name,
                "active": self._active,
                "max_concurrent": self.max_concurrent,
                "queued": self._queued,
                "max_queue": self.max_queue,
                "total_accepted": self._total_accepted,
                "total_rejected": self._total_rejected,
            }


class RateLimitExceededError(RuntimeError):
    """Raised when rate limit throughput is exceeded."""

    def __init__(self, name: str, retry_after: float):
        self.name = name
        self.retry_after = max(0.0, retry_after)
        super().__init__(
            f"Rate limit exceeded for '{name}'. Retry after {self.retry_after:.3f}s."
        )


class TokenBucketLimiter:
    """In-process token bucket rate limiter with smooth replenishment."""

    def __init__(
        self,
        name: str = "default",
        rate: float = 10.0,
        capacity: float = 10.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if rate <= 0.0:
            raise ValueError("rate must be > 0.0")
        if capacity <= 0.0:
            raise ValueError("capacity must be > 0.0")

        self.name = name
        self.rate = float(rate)
        self.capacity = float(capacity)
        self._clock = clock

        self._lock = threading.Lock()
        self._tokens = float(capacity)
        self._last_refill = self._clock()
        self._total_requests = 0
        self._total_throttled = 0

    def _refill(self, now: float) -> None:
        elapsed = now - self._last_refill
        if elapsed > 0.0:
            refill_amount = elapsed * self.rate
            self._tokens = min(self.capacity, self._tokens + refill_amount)
            self._last_refill = now

    def acquire(self, tokens: float = 1.0) -> bool:
        if tokens <= 0.0:
            raise ValueError("tokens must be > 0.0")

        with self._lock:
            now = self._clock()
            self._refill(now)
            self._total_requests += 1

            if self._tokens >= tokens:
                self._tokens -= tokens
                return True

            deficit = tokens - self._tokens
            retry_after = deficit / self.rate
            self._total_throttled += 1
            raise RateLimitExceededError(self.name, retry_after)

    def call(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        self.acquire(1.0)
        return func(*args, **kwargs)

    def wrap(self, func: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            return self.call(func, *args, **kwargs)
        return wrapper

    def metrics(self) -> dict[str, Any]:
        with self._lock:
            now = self._clock()
            self._refill(now)
            return {
                "name": self.name,
                "available_tokens": round(self._tokens, 3),
                "capacity": self.capacity,
                "rate": self.rate,
                "total_requests": self._total_requests,
                "total_throttled": self._total_throttled,
            }


class RetryExhaustedError(RuntimeError):
    """Raised when all retry attempts are exhausted without success."""

    def __init__(self, message: str, attempts: int, last_exception: Exception | None = None):
        self.attempts = attempts
        self.last_exception = last_exception
        super().__init__(message)


class RetryPolicy:
    """Defensive retry policy with exponential backoff and exception filtering."""

    def __init__(
        self,
        max_attempts: int = 3,
        initial_delay: float = 0.05,
        max_delay: float = 2.0,
        backoff_multiplier: float = 2.0,
        retry_on: tuple[type[Exception], ...] = (Exception,),
        abort_on: tuple[type[Exception], ...] = (),
        sleep_func: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if initial_delay < 0.0:
            raise ValueError("initial_delay must be >= 0.0")
        if max_delay < initial_delay:
            raise ValueError("max_delay must be >= initial_delay")
        if backoff_multiplier < 1.0:
            raise ValueError("backoff_multiplier must be >= 1.0")

        self.max_attempts = max_attempts
        self.initial_delay = initial_delay
        self.max_delay = max_delay
        self.backoff_multiplier = backoff_multiplier
        self.retry_on = retry_on
        self.abort_on = abort_on
        self._sleep_func = sleep_func

    def compute_delay(self, attempt: int) -> float:
        if attempt <= 1:
            delay = self.initial_delay
        else:
            factor = math.pow(self.backoff_multiplier, attempt - 1)
            delay = self.initial_delay * factor
        return min(self.max_delay, delay)

    def execute(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        last_exc: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            try:
                return func(*args, **kwargs)
            except Exception as exc:
                last_exc = exc
                if isinstance(exc, self.abort_on):
                    raise
                if not isinstance(exc, self.retry_on):
                    raise
                if attempt >= self.max_attempts:
                    break
                delay = self.compute_delay(attempt)
                self._sleep_func(delay)

        raise RetryExhaustedError(
            f"Operation failed after {self.max_attempts} attempts. Last error: {last_exc}",
            attempts=self.max_attempts,
            last_exception=last_exc,
        ) from last_exc

    def wrap(self, func: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            return self.execute(func, *args, **kwargs)
        return wrapper
