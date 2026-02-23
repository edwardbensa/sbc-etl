"""Use ISBNs from Open Library popular books to extract metadata from Google Books"""

# Imports
import json
import asyncio
import aiohttp
import aiosqlite
from loguru import logger
from tqdm.asyncio import tqdm_asyncio
from src.config import EXT_DATA_DIR, gcloud_key

# -----------------------------
# CONFIG
# -----------------------------
API_KEY = gcloud_key
CONCURRENCY = 100
BATCH_SIZE = 500


def load_isbns(path):
    """Load ISBNs from Open Library editions.json file."""
    with open(path, "r", encoding="utf-8") as f:
        editions = json.load(f)

    seen = {}
    for ed in editions:
        isbn = ed.get("isbn_13") or ed.get("isbn_10")
        key = "isbn_13" if ed.get("isbn_13") else "isbn_10"

        # Only keep the first occurrence
        if isbn not in seen and isbn is not None:
            seen[isbn] = {
                "type": key,
                "value": isbn,
                "eid": ed.get("edition_id"),
                "wid": ed.get("work_id")
                }

    return list(seen.values())

# -----------------------------
# RATE LIMITER (EMA + cooldown)
# -----------------------------
class RateLimiter:
    def __init__(self, alpha=0.3):
        self.avg_latency = 0
        self.alpha = alpha
        self.lock = asyncio.Lock()

    async def update_latency(self, latency):
        async with self.lock:
            self.avg_latency = (
                self.alpha * latency + (1 - self.alpha) * self.avg_latency
            )

    async def maybe_sleep(self):
        async with self.lock:
            if self.avg_latency > 1.5:
                sleep_time = min(10, self.avg_latency * 2)
                logger.info(
                    f"High API latency ({self.avg_latency:.2f}s). "
                    f"Sleeping {sleep_time:.1f}s."
                )
                await asyncio.sleep(sleep_time)


# -----------------------------
# RETRY LOGIC
# -----------------------------
async def async_retry(coro, max_attempts=5, base_backoff=1.5):
    """Async retry function decorator for A"""
    attempt = 1
    while True:
        try:
            return await coro()

        except aiohttp.ClientResponseError as exc:
            # Retry only 5xx or 429
            if exc.status not in (*range(500, 600), 429):
                raise
            error = exc

        except (
            aiohttp.ClientConnectionError,
            aiohttp.ServerTimeoutError,
            asyncio.TimeoutError,
            OSError,
        ) as exc:
            error = exc

        if attempt >= max_attempts:
            raise error

        wait = base_backoff ** attempt
        logger.warning(
            f"Retryable error: {error}. "
            f"Retrying in {wait:.1f}s (attempt {attempt}/{max_attempts})"
        )
        await asyncio.sleep(wait)
        attempt += 1


# -----------------------------
# GOOGLE BOOKS FETCH
# -----------------------------
async def fetch_google_book(session, isbn, rate_limiter):
    """Fetch Google Books data using ISBNs"""
    url = f"https://www.googleapis.com/books/v1/volumes?q=isbn:{isbn}&key={API_KEY}"

    async def do_request():
        start = asyncio.get_event_loop().time()

        async with session.get(url, timeout=10) as resp:
            latency = asyncio.get_event_loop().time() - start
            await rate_limiter.update_latency(latency)

            if resp.status == 429:
                logger.warning("Hit 429 rate limit. Sleeping 5s.")
                await asyncio.sleep(5)
                raise aiohttp.ClientResponseError(
                    resp.request_info, resp.history, status=429
                )

            if resp.status >= 500:
                raise aiohttp.ClientResponseError(
                    resp.request_info, resp.history, status=resp.status
                )

            if resp.status != 200:
                return None

            data = await resp.json()
            return data.get("items", [None])[0]

    result = await async_retry(do_request)
    await rate_limiter.maybe_sleep()
    return result


async def worker(session, queue, batch, counter, rate_limiter):
    """Create worker for extraction jobs."""
    while True:
        item = await queue.get()
        if item is None:
            queue.task_done()
            return

        idx, isbn_entry = item
        isbn = isbn_entry["value"]

        gb = await fetch_google_book(session, isbn, rate_limiter)

        batch.append({
            "idx": idx,
            "isbn": isbn,
            "type": isbn_entry["type"],
            "ol_eid": isbn_entry["eid"],
            "ol_wid": isbn_entry["wid"],
            "result": gb
        })

        counter["count"] += 1
        queue.task_done()


# SQLITE HELPERS
async def save_batch(db, batch):
    """Save batch of extracted data to SQLite"""
    async with db.execute("BEGIN"):
        for entry in batch:
            await db.execute(
                """
                INSERT OR REPLACE INTO google_books
                (idx, isbn, type, ol_eid, ol_wid, result_json)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    entry["idx"],
                    entry["isbn"],
                    entry["type"],
                    entry["ol_eid"],
                    entry["ol_wid"],
                    json.dumps(entry["result"])
                )
            )
    await db.commit()


async def get_resume_index(db):
    """Find index to resume fetch from."""
    async with db.execute("SELECT MAX(idx) FROM google_books") as cur:
        row = await cur.fetchone()
        return 0 if row[0] is None else row[0] + 1


async def progress_monitor(total, counter):
    """Async progress bar (tdqm)"""
    with tqdm_asyncio(total=total, desc="Fetching Google Books") as pbar:
        last = 0
        while True:
            await asyncio.sleep(0.2)
            current = counter["count"]
            pbar.update(current - last)
            last = current

            if current >= total:
                break


async def ingest_isbns(isbns, db_path):
    """Ingest Google Books data into SQLite"""
    db = await aiosqlite.connect(db_path)

    # Enable WAL mode
    await db.execute("PRAGMA journal_mode=WAL;")
    await db.execute("PRAGMA synchronous=NORMAL;")

    await db.execute(
        """
        CREATE TABLE IF NOT EXISTS google_books (
            idx INTEGER PRIMARY KEY,
            isbn TEXT,
            type TEXT,
            ol_eid TEXT,
            ol_wid TEXT,
            result_json TEXT
        )
        """
    )
    await db.commit()

    start_idx = await get_resume_index(db)
    logger.info(f"Resuming at index {start_idx} of {len(isbns)}")

    remaining = len(isbns) - start_idx
    counter = {"count": 0}

    queue = asyncio.Queue()
    batch = []
    rate_limiter = RateLimiter(alpha=0.3)

    connector = aiohttp.TCPConnector(limit=CONCURRENCY)
    async with aiohttp.ClientSession(connector=connector) as session:

        workers = [
            asyncio.create_task(worker(session, queue, batch, counter, rate_limiter))
            for i in range(CONCURRENCY)
        ]

        for idx in range(start_idx, len(isbns)):
            await queue.put((idx, isbns[idx]))

        for _ in workers:
            await queue.put(None)

        progress_task = asyncio.create_task(progress_monitor(remaining, counter))

        while any(not w.done() for w in workers):
            await asyncio.sleep(1)

            if len(batch) >= BATCH_SIZE:
                await save_batch(db, batch)
                batch.clear()

        if batch:
            await save_batch(db, batch)

        await asyncio.gather(*workers)
        await progress_task

    await db.close()


if __name__ == "__main__":
    isbn_list = load_isbns(EXT_DATA_DIR / "ol_editions.json")
    asyncio.run(ingest_isbns(isbn_list, EXT_DATA_DIR / "googlebooks.db"))
