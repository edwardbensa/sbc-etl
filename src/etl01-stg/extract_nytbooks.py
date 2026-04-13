"""Extract NYT bestsellers list."""

# Imports
import json
import time
from datetime import date, timedelta
import requests
import duckdb
from loguru import logger
from src.config import EXT_DATA_DIR, nyt_key



class NYTBooksIngestor:
    """
    Incrementally ingest NYT bestseller lists into DuckDB.
    Uses the overview endpoint (all lists for a given week).
    """

    def __init__(self, api_key, db_path, start_date=date(2019, 1, 6), sleep_seconds=5):
        self.api_key = api_key
        self.db_path = str(db_path)
        self.start_date = start_date
        self.sleep_seconds = sleep_seconds

        self.con = duckdb.connect(self.db_path)
        self._ensure_schema()

    # Schema
    def _ensure_schema(self):
        self.con.execute("""
            CREATE TABLE IF NOT EXISTS nyt_bestsellers (
                published_date DATE,
                list_name TEXT,
                title TEXT,
                author TEXT,
                rank INTEGER,
                weeks_on_list INTEGER,
                raw JSON
            );
        """)

    # API Fetch
    def fetch_week(self, date_str):
        """Fetch all bestselling books (overview) for a specified week."""
        url = "https://api.nytimes.com/svc/books/v3/lists/overview.json?"
        params = {"api-key": self.api_key, "published_date": date_str}

        try:
            r = requests.get(url, params=params, timeout=5)
            if r.status_code != 200:
                logger.warning(f"API returned {r.status_code} for {date_str}")
                return None
            return r.json()
        except requests.RequestException as e:
            logger.error(f"Request failed for {date_str}: {e}")
            return None

    # DB Helpers
    def date_already_processed(self, dt):
        """Check if the data is already processed."""
        result = self.con.execute(
            "SELECT 1 FROM nyt_bestsellers WHERE published_date = ?", 
            [dt]
        ).fetchone()
        return result is not None

    def insert_week(self, dt, data):
        """Insert the results from the fetch_week function."""
        for lst in data["results"]["lists"]:
            list_name = lst["list_name_encoded"]
            for book in lst["books"]:
                self.con.execute("""
                    INSERT INTO nyt_bestsellers 
                    (published_date, list_name, title, author, rank, weeks_on_list, raw)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, [
                    dt,
                    list_name,
                    book["title"],
                    book["author"],
                    book["rank"],
                    book["weeks_on_list"],
                    json.dumps(book)
                ])

    # Main Loader
    def run(self):
        """Iterate through a list of dates from start_date and populate database."""
        today = date.today()
        current = self.start_date

        while current <= today:
            dt = current.strftime("%Y-%m-%d")

            if self.date_already_processed(dt):
                logger.info(f"Skipping {dt} (already processed)")
            else:
                logger.info(f"Fetching {dt}")
                data = self.fetch_week(dt)
                if data:
                    self.insert_week(dt, data)
                    logger.info(f"Inserted data for {dt}")
                else:
                    logger.warning(f"No data for {dt}")

                time.sleep(self.sleep_seconds)

            current += timedelta(weeks=1)

        logger.info("Ingestion complete.")

    def close(self):
        """Close DuckDB connection."""
        self.con.close()



ingestor = NYTBooksIngestor(
    api_key=nyt_key,
    db_path=EXT_DATA_DIR / "nyt_books/nytbooks.duckdb",
    start_date=date(2019, 1, 6),
    sleep_seconds=10
)

ingestor.run()
ingestor.close()
