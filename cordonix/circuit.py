"""Circuit breaker state machine and execution containment."""

from collections.abc import Callable
from enum import StrEnum
from functools import wraps
import threading
import time
from typing import Any


class CircuitState(StrEnum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitBreakerOpenError(RuntimeError):
    """Raised when an operation is rejected because the circuit breaker is open."""

    def __init__(self, breaker_name: str, retry_after: float):
        self.breaker_name = breaker_name
        self.retry_after = max(0.0, retry_after)
        super().__init__(
            f"Circuit breaker '{breaker_name}' is OPEN. Retry available after {self.retry_after:.2f}s."
        )


class CircuitBreaker:
    """Protects call paths from repeated failures by fast-failing once tripped."""

    def __init__(
        self,
        name: str = "default",
        failure_threshold: int = 5,
        recovery_timeout: float = 10.0,
        half_open_max_trials: int = 2,
        expected_exceptions: tuple[type[Exception], ...] = (Exception,),
        ignored_exceptions: tuple[type[Exception], ...] = (),
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if recovery_timeout < 0.0:
            raise ValueError("recovery_timeout must be >= 0.0")
        if half_open_max_trials < 1:
            raise ValueError("half_open_max_trials must be >= 1")

        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.half_open_max_trials = half_open_max_trials
        self.expected_exceptions = expected_exceptions
        self.ignored_exceptions = ignored_exceptions
        self._clock = clock

        self._lock = threading.RLock()
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._consecutive_successes = 0
        self._last_state_change = self._clock()
        self._total_calls = 0
        self._total_successes = 0
        self._total_failures = 0
        self._total_short_circuits = 0

    @property
    def state(self) -> CircuitState:
        with self._lock:
            self._sync_state()
            return self._state

    def _sync_state(self) -> None:
        now = self._clock()
        if self._state == CircuitState.OPEN:
            if (now - self._last_state_change) >= self.recovery_timeout:
                self._state = CircuitState.HALF_OPEN
                self._consecutive_successes = 0
                self._last_state_change = now

    def before_execution(self) -> None:
        with self._lock:
            self._sync_state()
            if self._state == CircuitState.OPEN:
                self._total_short_circuits += 1
                remaining = self.recovery_timeout - (self._clock() - self._last_state_change)
                raise CircuitBreakerOpenError(self.name, remaining)
            self._total_calls += 1

    def record_success(self) -> None:
        with self._lock:
            self._total_successes += 1
            if self._state == CircuitState.HALF_OPEN:
                self._consecutive_successes += 1
                if self._consecutive_successes >= self.half_open_max_trials:
                    self._state = CircuitState.CLOSED
                    self._consecutive_failures = 0
                    self._consecutive_successes = 0
                    self._last_state_change = self._clock()
            elif self._state == CircuitState.CLOSED:
                self._consecutive_failures = 0

    def record_failure(self, exc: Exception) -> None:
        with self._lock:
            if isinstance(exc, self.ignored_exceptions):
                return
            if not isinstance(exc, self.expected_exceptions):
                return

            self._total_failures += 1
            if self._state == CircuitState.HALF_OPEN:
                self._state = CircuitState.OPEN
                self._consecutive_failures += 1
                self._last_state_change = self._clock()
            elif self._state == CircuitState.CLOSED:
                self._consecutive_failures += 1
                if self._consecutive_failures >= self.failure_threshold:
                    self._state = CircuitState.OPEN
                    self._last_state_change = self._clock()

    def reset(self) -> None:
        with self._lock:
            self._state = CircuitState.CLOSED
            self._consecutive_failures = 0
            self._consecutive_successes = 0
            self._last_state_change = self._clock()

    def call(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        self.before_execution()
        try:
            result = func(*args, **kwargs)
        except Exception as exc:
            self.record_failure(exc)
            raise
        else:
            self.record_success()
            return result

    def wrap(self, func: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            return self.call(func, *args, **kwargs)
        return wrapper

    def __enter__(self) -> "CircuitBreaker":
        self.before_execution()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        if exc_type is not None and isinstance(exc_val, Exception):
            self.record_failure(exc_val)
        else:
            self.record_success()
        return False

    def metrics(self) -> dict[str, Any]:
        with self._lock:
            self._sync_state()
            return {
                "name": self.name,
                "state": self._state.value,
                "consecutive_failures": self._consecutive_failures,
                "consecutive_successes": self._consecutive_successes,
                "total_calls": self._total_calls,
                "total_successes": self._total_successes,
                "total_failures": self._total_failures,
                "total_short_circuits": self._total_short_circuits,
            }
