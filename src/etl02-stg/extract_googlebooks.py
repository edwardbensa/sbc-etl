"""Use ISBNs from Open Library popular books to extract metadata from Google Books"""

# Imports
import json
import time
import random
import sqlite3
import asyncio
from pathlib import Path
from typing import Dict, Any, List, Tuple
import aiohttp
import aiosqlite
from aiolimiter import AsyncLimiter
from loguru import logger
from rich.live import Live
from rich.table import Table
from src.config import EXT_DATA_DIR, gcloud_key


DB_PATH = EXT_DATA_DIR / "googlebooks.db"
OL_EDITIONS_JSON = EXT_DATA_DIR / "ol_editions.json"
REQUESTS_PER_SECOND = 1
NUM_INGEST_WORKERS = 3
MAX_RETRIES = 5
NS_THRESHOLD = 25 # Null streak threshold
RL_THRESHOLD = 5 # Consecutive rate limit threshold before halting ingestion

# Load ISBNs from Open Library JSON
def load_isbns(path: Path) -> List[Dict[str, Any]]:
    """Load ISBNs from Open Library editions.json file."""
    with open(path, "r", encoding="utf-8") as f:
        editions = json.load(f)

    seen = {}
    for ed in editions:
        isbn = ed.get("isbn_13") or ed.get("isbn_10")
        key = "isbn_13" if ed.get("isbn_13") else "isbn_10"

        if isbn not in seen and isbn is not None:
            seen[isbn] = {
                "type": key,
                "value": isbn,
                "eid": ed.get("edition_id"),
                "wid": ed.get("work_id"),
            }

    return list(seen.values())

class GoogleBooksDB:
    """SQLite database wrapper for Google Books."""
    def __init__(self, path: Path):
        self.path = path
        self._ensure_schema()

    def _ensure_schema(self):
        conn = sqlite3.connect(self.path)
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS books (
                idx INTEGER PRIMARY KEY,
                isbn TEXT,
                type TEXT,
                ol_eid TEXT,
                ol_wid TEXT,
                result_json TEXT,
                last_attempt TEXT,
                retry_count INTEGER DEFAULT 0
            )
        """)
        conn.commit()
        conn.close()

    async def update_result(self, idx: int, result: dict):
        """Update results in table atomically."""
        def _write():
            conn = sqlite3.connect(self.path)
            cur = conn.cursor()
            cur.execute("""
                UPDATE books
                SET result_json = ?, last_attempt = datetime('now')
                WHERE idx = ?
            """, (json.dumps(result), idx))
            conn.commit()
            conn.close()

        await asyncio.to_thread(_write)

    async def increment_retry(self, idx: int):
        """Increment the retry count for a call."""
        def _write():
            conn = sqlite3.connect(self.path)
            cur = conn.cursor()
            cur.execute("""
                UPDATE books
                SET retry_count = retry_count + 1,
                    last_attempt = datetime('now')
                WHERE idx = ?
            """, (idx,))
            conn.commit()
            conn.close()

        await asyncio.to_thread(_write)

    async def get_missing(self, limit: int = 50) -> List[Tuple[int, str, int]]:
        """Find books that don't have results, including retry count."""
        def _read():
            conn = sqlite3.connect(self.path)
            cur = conn.cursor()
            cur.execute("""
                SELECT idx, isbn, retry_count FROM books
                WHERE result_json IS NULL
                ORDER BY idx
                LIMIT ?
            """, (limit,))
            rows = cur.fetchall()
            conn.close()
            return rows

        return await asyncio.to_thread(_read)

    async def existing_indices(self) -> List[int]:
        """Select indices from table."""
        def _read():
            conn = sqlite3.connect(self.path)
            cur = conn.cursor()
            cur.execute("SELECT idx FROM books ORDER BY idx")
            rows = [r[0] for r in cur.fetchall()]
            conn.close()
            return rows

        return await asyncio.to_thread(_read)

    async def count_non_null(self) -> int:
        """Count entries where result is not null."""
        def _read():
            conn = sqlite3.connect(self.path)
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM books WHERE result_json IS NOT NULL")
            (n,) = cur.fetchone()
            conn.close()
            return n

        return await asyncio.to_thread(_read)

    async def count_null(self) -> int:
        """Count entries where result is null."""
        def _read():
            conn = sqlite3.connect(self.path)
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM books WHERE result_json IS NULL")
            (n,) = cur.fetchone()
            conn.close()
            return n

        return await asyncio.to_thread(_read)

    async def count_retries(self) -> int:
        """Count all retries."""
        def _read():
            conn = sqlite3.connect(self.path)
            cur = conn.cursor()
            cur.execute("SELECT SUM(retry_count) FROM books")
            (n,) = cur.fetchone()
            conn.close()
            return n or 0

        return await asyncio.to_thread(_read)

    async def count_ingested(self) -> int:
        """Count everything in the table."""
        def _read():
            conn = sqlite3.connect(self.path)
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM books")
            (n,) = cur.fetchone()
            conn.close()
            return n
        return await asyncio.to_thread(_read)

    async def count_trailing_nulls(self, limit: int = 100) -> int:
        """Count the current consecutive null streak at the tail of the table."""
        def _read():
            conn = sqlite3.connect(self.path)
            cur = conn.cursor()
            cur.execute("""
                SELECT result_json FROM books
                ORDER BY idx DESC
                LIMIT ?
            """, (limit,))
            rows = cur.fetchall()
            conn.close()
            count = 0
            for (result_json,) in rows:
                if result_json is None:
                    count += 1
                else:
                    break
            return count
        return await asyncio.to_thread(_read)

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


class GoogleBooksIngestor:
    """
    DNA replication inspired Google Books ingest orchestrator.
    Delegates rate-limiting to AdaptiveFetch and focuses on workflow:
    - Ingest workers: fetch data and feed write queue, with local null streak tracking
    """

    def __init__(
        self,
        db: GoogleBooksDB,
        isbns: List[Dict[str, Any]],
        requests_per_sec: float = REQUESTS_PER_SECOND,
        num_workers: int = NUM_INGEST_WORKERS,
    ):
        self.db = db
        self.isbns = isbns
        self.total = len(isbns)
        self.num_workers = num_workers

        self.rate_limiter = AdaptiveFetch(max_rps=requests_per_sec, rl_threshold=RL_THRESHOLD)

        self.empty_missing_streak = 0
        self.empty_missing_threshold = 3

        self.ingest_queue: asyncio.Queue = asyncio.Queue()
        self.write_queue: asyncio.Queue = asyncio.Queue()
        self.stop_event = asyncio.Event()

    def _build_url(self, isbn: str) -> str:
        return f"https://www.googleapis.com/books/v1/volumes?q=isbn:{isbn}&key={gcloud_key}"

    # Workers

    async def writer_worker(self):
        """Single-threaded consumer that handles all disk I/O."""
        logger.info("Writer worker started")
        async with aiosqlite.connect(self.db.path) as conn:
            while not self.stop_event.is_set() or not self.write_queue.empty():
                try:
                    idx, entry, result, is_retry = await asyncio.wait_for(
                        self.write_queue.get(), timeout=1.0
                    )
                    res_json = json.dumps(result) if result else None

                    if is_retry:
                        await conn.execute("""
                            UPDATE books SET result_json = ?, last_attempt = datetime('now')
                            WHERE idx = ?
                        """, (res_json, idx))
                    else:
                        await conn.execute("""
                            INSERT OR REPLACE INTO books
                            (idx, isbn, type, ol_eid, ol_wid, result_json, last_attempt, retry_count)
                            VALUES (?, ?, ?, ?, ?, ?, datetime('now'),
                                    COALESCE((SELECT retry_count FROM books WHERE idx = ?), 0))
                        """, (idx, entry["value"], entry["type"], entry["eid"],
                              entry["wid"], res_json, idx))

                    await conn.commit()
                    self.write_queue.task_done()
                except asyncio.TimeoutError:
                    continue
        logger.info("Writer worker stopped")

    async def ingest_worker(self, name: str):
        """Primary ingest worker using session-bound streak and write queue."""
        logger.info(f"{name} started")
        local_null_streak = 0

        async with aiohttp.ClientSession() as session:
            while not self.stop_event.is_set():
                try:
                    idx = await asyncio.wait_for(self.ingest_queue.get(), timeout=1)
                except asyncio.TimeoutError:
                    continue

                if await self.rate_limiter.conditional_cooldown():
                    continue

                if idx is None:
                    self.ingest_queue.task_done()
                    break

                entry = self.isbns[idx]
                result = await self.rate_limiter.fetch(session, self._build_url(entry["value"]))

                if result == "RATE_LIMITED":
                    self.rate_limiter.record_rate_limit(name)
                    self.ingest_queue.put_nowait(idx)
                    self.ingest_queue.task_done()
                    continue

                if result == "RETRY_SIGNAL":
                    self.ingest_queue.put_nowait(idx)
                    self.ingest_queue.task_done()
                    continue

                self.rate_limiter.record_success()
                await self.write_queue.put((idx, entry, result, False))

                local_null_streak = 0 if result else local_null_streak + 1
                if local_null_streak >= NS_THRESHOLD:
                    logger.warning(f"{name}: Null streak threshold reached.")
                    self.stop_event.set()

                self.ingest_queue.task_done()

    async def correction_worker(self):
        """Retry null results with backoff and feed the write queue."""
        logger.info("Correction worker started")
        async with aiohttp.ClientSession() as session:
            while not self.stop_event.is_set():
                missing = await self.db.get_missing(limit=50)
                if not missing:
                    self.empty_missing_streak += 1
                    if self.empty_missing_streak >= self.empty_missing_threshold:
                        break
                    await asyncio.sleep(10)
                    continue

                self.empty_missing_streak = 0
                for idx, isbn, retry_count in missing:
                    if retry_count >= MAX_RETRIES or self.stop_event.is_set():
                        continue

                    result = await self.rate_limiter.fetch(session, self._build_url(isbn))
                    if result and result not in ["RATE_LIMITED", "RETRY_SIGNAL"]:
                        await self.write_queue.put((idx, {"value": isbn}, result, True))
                    else:
                        await self.db.increment_retry(idx)
                        await asyncio.sleep(2)

    async def dashboard(self):
        """CLI dashboard for progress monitoring."""
        logger.info("Dashboard started")
        start_time = asyncio.get_event_loop().time()
        initial_done = await self.db.count_non_null()

        # redirect_stderr=False prevents rich from capturing loguru's stderr output,
        # which causes the looping/stacked table rendering bug.
        with Live(refresh_per_second=2, redirect_stderr=False) as live:
            while not self.stop_event.is_set():
                done = await self.db.count_non_null()
                missing = await self.db.count_null()
                retries = await self.db.count_retries()
                ingested = await self.db.count_ingested()
                null_streak = await self.db.count_trailing_nulls()

                elapsed = asyncio.get_event_loop().time() - start_time
                delta = done - initial_done
                rate = delta / elapsed if elapsed > 0 else 0
                remaining = self.total - done
                eta_sec = remaining / rate if rate > 0 else float("inf")
                eta_str = f"{eta_sec / 3600:.1f}h" if eta_sec != float("inf") else "—"
                hit_rate = done / ingested if ingested > 0 else 0

                table = Table(title="Google Books Ingestion")
                table.add_column("Metric")
                table.add_column("Value")
                table.add_row("Total ISBNs", str(self.total))
                table.add_row("Completed", str(done))
                table.add_row("Missing", str(missing))
                table.add_row("Retries", str(retries))
                table.add_row("Progress", f"{done / self.total:.2%}")
                table.add_row("Rate", f"{rate:.1f} ISBN/s")
                table.add_row("ETA", eta_str)
                table.add_row("Hit rate", f"{hit_rate:.1%}")
                table.add_row("Null streak", str(null_streak))
                table.add_row("Current RPS", f"{self.rate_limiter.current_rps:.2f}")

                live.update(table)
                await asyncio.sleep(1)

        logger.info("Dashboard stopped")

    # Orchestration
    async def run(self):
        """Main orchestration."""
        existing = await self.db.existing_indices()
        start_idx = max(existing) + 1 if existing else 0

        for idx in range(start_idx, self.total):
            self.ingest_queue.put_nowait(idx)

        writer = asyncio.create_task(self.writer_worker())
        workers = [asyncio.create_task(self.ingest_worker(f"W{i}")) for i in range(self.num_workers)]
        correction = asyncio.create_task(self.correction_worker())
        dash = asyncio.create_task(self.dashboard())

        join_task = asyncio.create_task(self.ingest_queue.join())
        stop_task = asyncio.create_task(self.stop_event.wait())
        pending: set = set()
        try:
            _, pending = await asyncio.wait(
                [join_task, stop_task],
                return_when=asyncio.FIRST_COMPLETED,
            )
        except Exception:
            pending = set()
            raise
        finally:
            for task in pending:
                task.cancel()

        self.stop_event.set()

        for _ in workers:
            self.ingest_queue.put_nowait(None)
        await asyncio.gather(*workers, writer, correction, dash, return_exceptions=True)
        logger.info("Ingestion complete.")


async def main():
    """Run pipeline."""
    isbns = load_isbns(OL_EDITIONS_JSON)
    db = GoogleBooksDB(DB_PATH)

    ingestor = GoogleBooksIngestor(
        db=db,
        isbns=isbns,
        requests_per_sec=REQUESTS_PER_SECOND,
        num_workers=3
    )

    await ingestor.run()


if __name__ == "__main__":
    asyncio.run(main())
