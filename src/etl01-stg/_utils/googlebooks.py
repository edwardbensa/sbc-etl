"""Google Books extraction utility functions."""

# Imports
import json
import sqlite3
import asyncio
from pathlib import Path
from typing import Dict, Any, List, Tuple
import aiohttp
import aiosqlite
from loguru import logger
from rich.live import Live
from rich.table import Table
from src.config import gcloud_key, gb_key
from src.utils.scrapers import AdaptiveFetch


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
        specs: dict
    ):
        self.db = db
        self.isbns = isbns
        self.specs = specs
        self.rate_limiter = AdaptiveFetch(
            max_rps=specs["requests_per_sec"],
            rl_threshold=specs["rl_threshold"]
            )
        self.ingest_queue: asyncio.Queue = asyncio.Queue()
        self.write_queue: asyncio.Queue = asyncio.Queue()
        self.stop_event = asyncio.Event()

    def _build_url(self, isbn: str) -> str:
        return f"https://www.googleapis.com/books/v1/volumes?q=isbn:{isbn}&key={gcloud_key}"

    def _select_url(self, isbn: str, selection: int) -> str:
        urls = {
            1: f"https://www.googleapis.com/books/v1/volumes?q=isbn:{isbn}&key={gb_key}",
            2: f"https://www.googleapis.com/books/v1/volumes?q=isbn:{isbn}&key={gcloud_key}",
            3: f"https://www.googleapis.com/books/v1/volumes?q=isbn:{isbn}",
        }
        return urls[min(selection, 3)]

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
        null_streak_threshold = self.specs["null_streak_threshold"]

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
                isbn = entry["value"]
                url_selection = 1
                url = self._select_url(isbn, url_selection)
                result = await self.rate_limiter.fetch(session, url)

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
                if local_null_streak >= null_streak_threshold:
                    logger.warning(f"{name}: Null streak threshold reached.")
                    self.stop_event.set()

                self.ingest_queue.task_done()

    async def correction_worker(self):
        """Retry null results with backoff and feed the write queue."""
        logger.info("Correction worker started")

        empty_missing_streak = self.specs["empty_missing_streak"]
        empty_missing_threshold = self.specs["empty_missing_threshold"]
        max_retries = self.specs["max_retries"]

        async with aiohttp.ClientSession() as session:
            while not self.stop_event.is_set():
                missing = await self.db.get_missing(limit=50)
                if not missing:
                    empty_missing_streak += 1
                    if empty_missing_streak >= empty_missing_threshold:
                        break
                    await asyncio.sleep(10)
                    continue

                empty_missing_streak = 0
                for idx, isbn, retry_count in missing:
                    if retry_count >= max_retries or self.stop_event.is_set():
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
        total = len(self.isbns)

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
                remaining = total - done
                eta_sec = remaining / rate if rate > 0 else float("inf")
                eta_str = f"{eta_sec / 3600:.1f}h" if eta_sec != float("inf") else "—"
                hit_rate = done / ingested if ingested > 0 else 0

                table = Table(title="Google Books Ingestion")
                table.add_column("Metric")
                table.add_column("Value")
                table.add_row("Total ISBNs", str(total))
                table.add_row("Completed", str(done))
                table.add_row("Missing", str(missing))
                table.add_row("Retries", str(retries))
                table.add_row("Progress", f"{done / total:.2%}")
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
        num_writers = self.specs["num_writers"]
        total = len(self.isbns)

        for idx in range(start_idx, total):
            self.ingest_queue.put_nowait(idx)

        writer = asyncio.create_task(self.writer_worker())
        workers =[asyncio.create_task(self.ingest_worker(f"W{i}")) for i in range(num_writers)]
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
