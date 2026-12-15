"""Process-local circuit breaker with generation-safe, single recovery trials."""
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

Outcome = Literal["success", "failure", "neutral"]


@dataclass(frozen=True)
class Trial:
    generation: int
    recovery: bool


class CircuitBreaker:
    """All state changes are synchronous on the gateway event loop.

    Outcomes of concurrent requests from an obsolete generation are ignored.
    A neutral outcome (e.g. caller cancellation) cannot certify recovery.
    """

    def __init__(self, threshold: int = 3, cooldown: float = 15.0,
                 clock: Callable[[], float] = time.monotonic):
        if threshold < 1 or not math.isfinite(cooldown) or cooldown <= 0:
            raise ValueError("Circuit breaker threshold and cooldown must be positive")
        self.threshold = threshold
        self.cooldown = cooldown
        self.clock = clock
        self.state = "closed"
        self.failures = 0
        self.generation = 0
        self.retry_at = 0.0
        self.observation = "unknown"

    def available(self) -> bool:
        return self.state == "closed" or (
            self.state == "open" and self.clock() >= self.retry_at
        )

    def acquire(self) -> Trial | None:
        if self.state == "closed":
            return Trial(self.generation, False)
        if self.state == "open" and self.clock() >= self.retry_at:
            self.state = "half_open"
            return Trial(self.generation, True)
        return None

    def _open(self) -> None:
        self.state = "open"
        self.generation += 1
        self.retry_at = self.clock() + self.cooldown

    def finish(self, trial: Trial, outcome: Outcome) -> None:
        if trial.generation != self.generation:
            return
        if trial.recovery:
            if self.state != "half_open":
                return
            if outcome == "success":
                self.state = "closed"
                self.generation += 1
                self.failures = 0
                self.observation = "success"
            else:
                if outcome == "failure":
                    self.observation = "failure"
                self._open()
            return
        if self.state != "closed":
            return
        if outcome == "success":
            self.failures = 0
            self.observation = "success"
        elif outcome == "failure":
            self.failures += 1
            self.observation = "failure"
            if self.failures >= self.threshold:
                self._open()

    def snapshot(self) -> dict:
        return {
            "circuit": self.state,
            "last_observation": self.observation,
            "eligible_for_attempt": self.available(),
        }
