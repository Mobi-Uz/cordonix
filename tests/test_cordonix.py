"""Unit tests for the Cordonix defensive resilience engine."""

import unittest
from cordonix import (
    Bulkhead,
    BulkheadFullError,
    CircuitBreaker,
    CircuitBreakerOpenError,
    CircuitState,
    RateLimitExceededError,
    ResiliencePipeline,
    RetryExhaustedError,
    RetryPolicy,
    TokenBucketLimiter,
)


class FakeClock:
    """Deterministic controllable clock for time-independent tests."""

    def __init__(self, initial_time: float = 1000.0) -> None:
        self._time = initial_time

    def __call__(self) -> float:
        return self._time

    def advance(self, seconds: float) -> None:
        self._time += seconds


class TestCircuitBreaker(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.breaker = CircuitBreaker(
            name="test_cb",
            failure_threshold=3,
            recovery_timeout=10.0,
            half_open_max_trials=2,
            clock=self.clock,
        )

    def test_initial_state_and_success(self) -> None:
        self.assertEqual(self.breaker.state, CircuitState.CLOSED)
        result = self.breaker.call(lambda x: x * 2, 21)
        self.assertEqual(result, 42)
        metrics = self.breaker.metrics()
        self.assertEqual(metrics["total_successes"], 1)
        self.assertEqual(metrics["consecutive_failures"], 0)

    def test_trips_to_open_after_threshold_failures(self) -> None:
        def failing_action() -> None:
            raise ValueError("service failure")

        for _ in range(2):
            with self.assertRaises(ValueError):
                self.breaker.call(failing_action)
            self.assertEqual(self.breaker.state, CircuitState.CLOSED)

        # 3rd failure trips the breaker
        with self.assertRaises(ValueError):
            self.breaker.call(failing_action)

        self.assertEqual(self.breaker.state, CircuitState.OPEN)

        # Subsequent call fast-fails without executing function
        with self.assertRaises(CircuitBreakerOpenError) as ctx:
            self.breaker.call(lambda: 99)
        self.assertIn("test_cb", str(ctx.exception))
        self.assertAlmostEqual(ctx.exception.retry_after, 10.0)

    def test_half_open_recovery_success(self) -> None:
        for _ in range(3):
            try:
                self.breaker.call(lambda: (_ for _ in ()).throw(RuntimeError("err")))
            except RuntimeError:
                pass

        self.assertEqual(self.breaker.state, CircuitState.OPEN)

        # Advance clock past recovery timeout
        self.clock.advance(10.5)
        self.assertEqual(self.breaker.state, CircuitState.HALF_OPEN)

        # First trial success in HALF_OPEN
        self.breaker.call(lambda: "trial 1")
        self.assertEqual(self.breaker.state, CircuitState.HALF_OPEN)

        # Second trial success completes recovery to CLOSED
        self.breaker.call(lambda: "trial 2")
        self.assertEqual(self.breaker.state, CircuitState.CLOSED)

    def test_half_open_failure_immediately_reopens(self) -> None:
        for _ in range(3):
            try:
                self.breaker.call(lambda: 1 / 0)
            except ZeroDivisionError:
                pass

        self.assertEqual(self.breaker.state, CircuitState.OPEN)
        self.clock.advance(10.1)
        self.assertEqual(self.breaker.state, CircuitState.HALF_OPEN)

        # Failure during HALF_OPEN trips immediately to OPEN
        with self.assertRaises(ZeroDivisionError):
            self.breaker.call(lambda: 1 / 0)

        self.assertEqual(self.breaker.state, CircuitState.OPEN)

    def test_ignored_exceptions_do_not_trip_circuit(self) -> None:
        breaker = CircuitBreaker(
            name="filter_cb",
            failure_threshold=2,
            ignored_exceptions=(KeyError,),
            clock=self.clock,
        )
        for _ in range(5):
            with self.assertRaises(KeyError):
                breaker.call(lambda: {}.__getitem__("missing"))

        self.assertEqual(breaker.state, CircuitState.CLOSED)
        self.assertEqual(breaker.metrics()["total_failures"], 0)

    def test_context_manager_usage(self) -> None:
        with self.breaker:
            val = 10 + 20
        self.assertEqual(val, 30)
        self.assertEqual(self.breaker.metrics()["total_successes"], 1)

    def test_reset_manual(self) -> None:
        for _ in range(3):
            try:
                self.breaker.call(lambda: 1 / 0)
            except ZeroDivisionError:
                pass
        self.assertEqual(self.breaker.state, CircuitState.OPEN)
        self.breaker.reset()
        self.assertEqual(self.breaker.state, CircuitState.CLOSED)


class TestBulkhead(unittest.TestCase):
    def test_bulkhead_allows_within_capacity(self) -> None:
        bulkhead = Bulkhead(name="fast_bh", max_concurrent=2, max_queue=0)
        res1 = bulkhead.call(lambda: "one")
        res2 = bulkhead.call(lambda: "two")
        self.assertEqual(res1, "one")
        self.assertEqual(res2, "two")

    def test_bulkhead_rejection_when_full(self) -> None:
        bulkhead = Bulkhead(name="tight_bh", max_concurrent=1, max_queue=0)
        bulkhead.acquire()
        try:
            with self.assertRaises(BulkheadFullError) as ctx:
                bulkhead.acquire(timeout=0.0)
            self.assertEqual(ctx.exception.name, "tight_bh")
        finally:
            bulkhead.release()

    def test_bulkhead_metrics(self) -> None:
        bulkhead = Bulkhead(name="metric_bh", max_concurrent=3, max_queue=2)
        with bulkhead:
            m = bulkhead.metrics()
            self.assertEqual(m["active"], 1)
            self.assertEqual(m["total_accepted"], 1)

        m = bulkhead.metrics()
        self.assertEqual(m["active"], 0)


class TestTokenBucketLimiter(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock(100.0)
        self.limiter = TokenBucketLimiter(
            name="api_rl",
            rate=2.0,
            capacity=4.0,
            clock=self.clock,
        )

    def test_initial_burst_allowed(self) -> None:
        for _ in range(4):
            self.assertTrue(self.limiter.acquire(1.0))

        with self.assertRaises(RateLimitExceededError) as ctx:
            self.limiter.acquire(1.0)
        self.assertAlmostEqual(ctx.exception.retry_after, 0.5, places=2)

    def test_refill_replenishes_tokens(self) -> None:
        for _ in range(4):
            self.limiter.acquire(1.0)

        # Advance clock by 1 second -> should add 2 tokens (rate=2.0)
        self.clock.advance(1.0)
        self.assertTrue(self.limiter.acquire(1.0))
        self.assertTrue(self.limiter.acquire(1.0))

        with self.assertRaises(RateLimitExceededError):
            self.limiter.acquire(1.0)

    def test_capacity_cap(self) -> None:
        self.clock.advance(100.0)  # Wait a long time
        m = self.limiter.metrics()
        self.assertEqual(m["available_tokens"], 4.0)  # capped at capacity


class TestRetryPolicy(unittest.TestCase):
    def test_retry_success_after_failures(self) -> None:
        clock = FakeClock()
        recorded_delays: list[float] = []

        def fake_sleep(d: float) -> None:
            recorded_delays.append(d)
            clock.advance(d)

        policy = RetryPolicy(
            max_attempts=4,
            initial_delay=0.1,
            max_delay=1.0,
            backoff_multiplier=2.0,
            sleep_func=fake_sleep,
        )

        attempts = 0

        def flaky_service() -> str:
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise ConnectionError(f"Attempt {attempts} failed")
            return "recovered"

        result = policy.execute(flaky_service)
        self.assertEqual(result, "recovered")
        self.assertEqual(attempts, 3)
        self.assertEqual(len(recorded_delays), 2)
        self.assertAlmostEqual(recorded_delays[0], 0.1)
        self.assertAlmostEqual(recorded_delays[1], 0.2)

    def test_retry_exhaustion_raises_error(self) -> None:
        clock = FakeClock()
        policy = RetryPolicy(max_attempts=3, sleep_func=clock.advance)

        def always_fails() -> None:
            raise ValueError("fatal")

        with self.assertRaises(RetryExhaustedError) as ctx:
            policy.execute(always_fails)

        self.assertEqual(ctx.exception.attempts, 3)
        self.assertIsInstance(ctx.exception.last_exception, ValueError)

    def test_retry_abort_on_exception(self) -> None:
        policy = RetryPolicy(max_attempts=3, abort_on=(TypeError,))

        def abort_early() -> None:
            raise TypeError("invalid argument type")

        with self.assertRaises(TypeError):
            policy.execute(abort_early)


class TestResiliencePipeline(unittest.TestCase):
    def test_pipeline_integration(self) -> None:
        clock = FakeClock()
        cb = CircuitBreaker(name="p_cb", failure_threshold=2, clock=clock)
        bh = Bulkhead(name="p_bh", max_concurrent=2)
        rl = TokenBucketLimiter(name="p_rl", rate=10.0, capacity=10.0, clock=clock)
        rp = RetryPolicy(max_attempts=2, sleep_func=clock.advance)

        pipeline = ResiliencePipeline(
            name="main_pipeline",
            circuit_breaker=cb,
            bulkhead=bh,
            limiter=rl,
            retry_policy=rp,
        )

        @pipeline.wrap
        def calculate(a: int, b: int) -> int:
            return a + b

        self.assertEqual(calculate(10, 25), 35)

        # Verify telemetry integration
        stats = pipeline.telemetry()
        self.assertEqual(stats["name"], "main_pipeline")
        self.assertEqual(stats["circuit_breaker"]["state"], "CLOSED")
        self.assertEqual(stats["circuit_breaker"]["total_successes"], 1)
        self.assertEqual(stats["bulkhead"]["active"], 0)
        self.assertEqual(stats["limiter"]["total_requests"], 1)


if __name__ == "__main__":
    unittest.main()
