"""Scraping tools."""

# Imports
import time
import random
import asyncio
import aiohttp
from aiolimiter import AsyncLimiter
from loguru import logger


class AdaptiveFetch:
    """
    Reusable adaptive rate limiter for async HTTP pipelines.

    Wraps aiolimiter.AsyncLimiter with:
      - Dynamic RPS adjustment based on API feedback (429s / successes)
      - Cooldown mode after RL_THRESHOLD consecutive 429s
      - Safe sub-1 RPS support (avoids AsyncLimiter ValueError)

    Usage:
        limiter = AdaptiveRateLimiter(max_rps=5)
        result = await limiter.fetch(session, url)
        # Returns response JSON, None (no result), "RATE_LIMITED", or "RETRY_SIGNAL"
    """

    def __init__(
        self,
        max_rps: float = 5.0,
        min_rps: float = 0.2,
        cooldown_factor: float = 0.5,
        recovery_factor: float = 1.1,
        cooldown_seconds: float = 30,
        rl_threshold: int = 5,
    ):
        self.max_rps = max_rps
        self.min_rps = min_rps
        self.cooldown_factor = cooldown_factor
        self.recovery_factor = recovery_factor
        self.cooldown_seconds = cooldown_seconds
        self.rl_threshold = rl_threshold

        self.current_rps = max_rps
        self.cooldown_until: float = 0
        self.rate_limit_counter: int = 0
        self._limiter = self._make_limiter(self.current_rps)

    # Internal helpers

    def _make_limiter(self, rps: float) -> AsyncLimiter:
        """
        Build an AsyncLimiter that safely handles sub-1 RPS.

        AsyncLimiter(max_rate, time_period) sets bucket capacity = max_rate,
        so max_rate must be >= 1 or a single acquire(1) raises ValueError.
        For slow rates we keep capacity=1 and stretch the time window instead.
        """
        if rps >= 1.0:
            return AsyncLimiter(rps, 1)
        else:
            return AsyncLimiter(1, 1.0 / rps)

    def adjust_rate(self, was_rate_limited: bool) -> None:
        """
        Dynamically adjust RPS based on API feedback.
        Only rebuilds limiter on meaningful change.
        """
        old_rps = self.current_rps
        if was_rate_limited:
            self.current_rps = max(self.min_rps, self.current_rps * self.cooldown_factor)
        else:
            self.current_rps = min(self.max_rps, self.current_rps * self.recovery_factor)

        if abs(self.current_rps - old_rps) > 0.01:
            self._limiter = self._make_limiter(self.current_rps)
            logger.info(f"Adjusted RPS → {self.current_rps:.2f}")

    async def conditional_cooldown(self) -> bool:
        """Sleep 1s and return True if currently in cooldown mode."""
        if time.time() < self.cooldown_until:
            await asyncio.sleep(1)
            return True
        return False

    def record_rate_limit(self, worker_name: str = "") -> bool:
        """
        Increment 429 counter, trigger cooldown if threshold reached.
        Returns True if cooldown was just entered.
        """
        self.rate_limit_counter += 1
        label = f"{worker_name}: " if worker_name else ""
        logger.warning(f"{label}Rate limit ({self.rate_limit_counter}/{self.rl_threshold}).")
        self.adjust_rate(was_rate_limited=True)

        if self.rate_limit_counter >= self.rl_threshold:
            logger.error(f"{label}Entering cooldown for {self.cooldown_seconds}s.")
            self.cooldown_until = time.time() + self.cooldown_seconds
            self.rate_limit_counter = 0
            return True
        return False

    def record_success(self) -> None:
        """Reset 429 counter and nudge RPS upward after a successful fetch."""
        self.rate_limit_counter = 0
        self.adjust_rate(was_rate_limited=False)

    # Fetch wrapper
    async def fetch(self, session: aiohttp.ClientSession, url: str):
        """
        Fetch a URL with rate limiting and jitter.

        Returns:
            dict | None       — parsed JSON body (or None if no items / non-200)
            "RATE_LIMITED"    — HTTP 429
            "RETRY_SIGNAL"    — network/timeout error, caller should requeue
        """
        async with self._limiter:
            try:
                await asyncio.sleep(random.uniform(0.1, 0.4))  # jitter

                async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as r:
                    if r.status == 429:
                        logger.error("429 Too Many Requests.")
                        return "RATE_LIMITED"
                    if r.status != 200:
                        return None

                    data = await r.json()
                    return data.get("items", [None])[0]

            except (aiohttp.ClientError, asyncio.TimeoutError):
                return "RETRY_SIGNAL"
            except Exception as e:  # pylint: disable=W0718
                logger.error(f"Unexpected fetch error: {e}")
                return None
