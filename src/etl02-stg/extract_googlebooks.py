"""Use ISBNs from Open Library popular books to extract metadata from Google Books"""

# Imports
import asyncio
import json
import random
import sqlite3
from pathlib import Path
from typing import Optional, Dict, Any, List, Tuple

import aiohttp
from aiolimiter import AsyncLimiter
from loguru import logger
from rich.live import Live
from rich.table import Table

from src.config import EXT_DATA_DIR


DB_PATH = EXT_DATA_DIR / "googlebooks.db"
OL_EDITIONS_JSON = EXT_DATA_DIR / "ol_editions.json"

REQUESTS_PER_SECOND = 5
NUM_INGEST_WORKERS = 3
MAX_RETRIES = 5
NS_THRESHOLD = 25 # Null streak threshold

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

    async def save_result(self, idx: int, entry: Dict[str, Any], result: Optional[dict]):
        """Save results to table atomically."""
        def _write():
            conn = sqlite3.connect(self.path)
            cur = conn.cursor()
            cur.execute("""
                INSERT OR REPLACE INTO books
                (idx, isbn, type, ol_eid, ol_wid, result_json, last_attempt, retry_count)
                VALUES (?, ?, ?, ?, ?, ?, datetime('now'),
                        COALESCE((SELECT retry_count FROM books WHERE idx = ?), 0))
            """, (
                idx,
                entry["value"],
                entry["type"],
                entry["eid"],
                entry["wid"],
                json.dumps(result) if result else None,
                idx,
            ))
            conn.commit()
            conn.close()

        await asyncio.to_thread(_write)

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
    DNA replication inspired Google Books ingest orchestrator,
    featuring a 'leading' ingestor to fetch data by iterating through the listed ISBNs
    and 'lagging' corrector to retry the ISBNs which have null results.
    """
    def __init__(self, db, isbns, requests_per_sec=5, num_workers=3):
        self.db = db
        self.isbns = isbns
        self.total = len(isbns)
        self.num_workers = num_workers

        self.limiter = AsyncLimiter(requests_per_sec, 1)
        self.ingest_queue = asyncio.Queue()
        self.stop_event = asyncio.Event()

        # Correction stop condition
        self.empty_missing_streak = 0
        self.empty_missing_threshold = 3  # stop after 3 consecutive empty checks

    # Fetch with rate limiting
    async def fetch(self, session, isbn):
        """Fetch Google Books data using ISBNs."""
        url = f"https://www.googleapis.com/books/v1/volumes?q=isbn:{isbn}"
        async with self.limiter:
            try:
                async with session.get(url, timeout=10) as r:
                    if r.status != 200:
                        return None
                    data = await r.json()
                    return data["items"][0] if "items" in data else None
            except (aiohttp.ClientError, asyncio.TimeoutError, json.JSONDecodeError, KeyError):
                return None

    # Ingestion worker (leading)
    async def ingest_worker(self, name):
        """Primary ingest worker(s)."""
        logger.info(f"{name} started")
        async with aiohttp.ClientSession() as session:
            while not self.stop_event.is_set():
                try:
                    idx = await asyncio.wait_for(self.ingest_queue.get(), timeout=1)
                except asyncio.TimeoutError:
                    continue

                if idx is None:
                    self.ingest_queue.task_done()
                    break

                entry = self.isbns[idx]
                result = await self.fetch(session, entry["value"])
                await self.db.save_result(idx, entry, result)

                null_streak = await self.db.count_trailing_nulls()
                if null_streak >= NS_THRESHOLD:
                    logger.warning(f"Last {NS_THRESHOLD} results all null — stopping pipeline.")
                    self.stop_event.set()

                self.ingest_queue.task_done()

        logger.info(f"{name} stopped")

    # Correction worker (trailing)
    async def correction_worker(self):
        """Retry cases where result is null with exponential backoff."""
        logger.info("Correction worker started")
        async with aiohttp.ClientSession() as session:
            while not self.stop_event.is_set():
                missing = await self.db.get_missing(limit=50)

                if not missing:
                    self.empty_missing_streak += 1
                    if self.empty_missing_streak >= self.empty_missing_threshold:
                        logger.info("Correction worker: no missing rows for a while, stopping.")
                        self.stop_event.set()
                        break

                    await asyncio.sleep(5)
                    continue

                self.empty_missing_streak = 0

                for idx, isbn, retry_count in missing:
                    if retry_count >= MAX_RETRIES:
                        continue
                    backoff = 2
                    while not self.stop_event.is_set():
                        result = await self.fetch(session, isbn)
                        if result:
                            await self.db.update_result(idx, result)
                            break

                        await self.db.increment_retry(idx)
                        await asyncio.sleep(backoff + random.random())
                        backoff = min(backoff * 2, 60)

        logger.info("Correction worker stopped")

    # Dashboard
    async def dashboard(self):
        """CLI dashboard for progress monitoring."""
        logger.info("Dashboard started")
        start_time = asyncio.get_event_loop().time()
        initial_done = await self.db.count_non_null()

        with Live(refresh_per_second=2) as live:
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
                eta_str = f"{eta_sec/3600:.1f}h" if eta_sec != float("inf") else "—"
                hit_rate = done / ingested if ingested > 0 else 0

                table = Table(title="Google Books Ingestion Status")
                table.add_column("Metric")
                table.add_column("Value")

                table.add_row("Total ISBNs", str(self.total))
                table.add_row("Completed", str(done))
                table.add_row("Missing", str(missing))
                table.add_row("Retries", str(retries))
                table.add_row("Progress", f"{done/self.total:.2%}")
                table.add_row("Rate", f"{rate:.1f} ISBN/s")
                table.add_row("ETA", eta_str)
                table.add_row("Hit rate", f"{hit_rate:.1%}")
                table.add_row("Null streak", str(null_streak))

                live.update(table)
                await asyncio.sleep(1)

        logger.info("Dashboard stopped")

    # Orchestration
    async def run(self):
        """Main orchestration function."""
        existing = await self.db.existing_indices()
        start_idx = max(existing) + 1 if existing else 0
        logger.info(f"Resuming ingestion at index {start_idx}")

        for idx in range(start_idx, self.total):
            self.ingest_queue.put_nowait(idx)

        workers = [
            asyncio.create_task(self.ingest_worker(f"W{i}"))
            for i in range(self.num_workers)
        ]
        correction = asyncio.create_task(self.correction_worker())
        dash = asyncio.create_task(self.dashboard())

        # Wait for either queue completion or an early stop signal
        queue_done = asyncio.create_task(self.ingest_queue.join())
        stop_triggered = asyncio.create_task(self.stop_event.wait())
        await asyncio.wait([queue_done, stop_triggered], return_when=asyncio.FIRST_COMPLETED)

        # Cancel whichever didn't finish
        queue_done.cancel()
        stop_triggered.cancel()

        self.stop_event.set()  # ensure everything winds down

        for _ in workers:
            self.ingest_queue.put_nowait(None)

        await asyncio.gather(*workers, return_exceptions=True)
        await asyncio.gather(correction, dash, return_exceptions=True)

        logger.info("Ingestion complete.")


async def main():
    """Run pipeline."""
    isbns = load_isbns(OL_EDITIONS_JSON)
    db = GoogleBooksDB(DB_PATH)

    ingestor = GoogleBooksIngestor(
        db=db,
        isbns=isbns,
        requests_per_sec=5,
        num_workers=3
    )

    await ingestor.run()

asyncio.run(main())


if __name__ == "__main__":
    asyncio.run(main())
