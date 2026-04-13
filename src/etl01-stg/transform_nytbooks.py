"""Filter raw list of books in NYT bestsellers list"""

# Imports
import re
import json
import duckdb
import polars as pl
from loguru import logger
from src.config import EXT_DATA_DIR, EXTERNAL_DIR


# Load
con = duckdb.connect(EXT_DATA_DIR / "nyt_books/nytbooks.duckdb")
df = con.execute("SELECT * FROM nyt_bestsellers").df()
logger.info("Loaded books from database.")
con.close()

# Find unique (last)
logger.info("Cleaning started...")
logger.info("Finding unique books by title and author...")
df["new_idx"] = df["title"] + df["author"]
df = df.groupby(by=["new_idx"]).last().sort_values(by=["title", "author"])

# Filter
WEEKS_CUTOFF = 3

keep_map = {
    'advice-how-to-and-miscellaneous': False,
    'audio-fiction': True,
    'audio-nonfiction': True,
    'business-books': False,
    'childrens-middle-grade-hardcover': False,
    'combined-print-and-e-book-fiction': False,
    'combined-print-and-e-book-nonfiction': False,
    'graphic-books-and-manga': True,
    'hardcover-fiction': True,
    'hardcover-nonfiction': True,
    'mass-market-monthly': False,
    'middle-grade-paperback-monthly': False,
    'paperback-nonfiction': True,
    'picture-books': False,
    'science': False,
    'series-books': True,
    'sports': False,
    'trade-fiction-paperback': False,
    'young-adult-hardcover': False,
    'young-adult-paperback-monthly': False
}

logger.info("Filtering books using keep map and weeks cutoff...")
df["keep"] = df["list_name"].apply(lambda x: keep_map[x])
df = df[df["keep"] == True].drop(columns="keep")
df = df[df["weeks_on_list"] > WEEKS_CUTOFF]
df = df.reset_index(drop=True)

logger.success("Cleaning complete.")


# Make raw documents. Save as JSON
raw = [json.loads(x) for x in df["raw"].tolist()]

with open(EXT_DATA_DIR / "nyt_books/bestsellers_raw.json", "w", encoding="utf-8") as f:
    json.dump(raw, f, indent=2)

logger.success(f"Raw JSON saved to {EXT_DATA_DIR / "nyt_books"}.")

# Make cleaned documents. Add Open Library work ids. Save as JSON
cleaned = []
for i, doc in enumerate(raw):
    new_doc = {}

    new_doc["idx"] = i
    new_doc["title"] = doc["title"].title()
    new_doc["author"] = re.sub(r'\s(?:and|with)\s', ', ', doc["author"]).split(", ")
    new_doc["description"] = doc["description"]
    new_doc["isbn_10"] = None if doc["primary_isbn10"] == "" else doc["primary_isbn10"]
    new_doc["isbn_13"] = None if doc["primary_isbn13"] == "" else doc["primary_isbn13"]
    new_doc["nyt_uri"] = doc["book_uri"]
    new_doc["amazon_url"] = doc["amazon_product_url"]
    new_doc["cover_url"] = doc["book_image"]
    new_doc["weeks_on_list"] = doc["weeks_on_list"]

    cleaned.append(new_doc)

editions = pl.read_parquet(EXTERNAL_DIR / "ol_dump_editions_2026-01-31.parquet")
nyt = pl.DataFrame(cleaned).join(editions["isbn_13", "work_id"], on="isbn_13")
nyt = nyt.rename({"work_id": "ol_wid"})
cleaned = nyt.sort(by=["idx"]).to_dicts()

with open(EXT_DATA_DIR / "nyt_books.json", "w", encoding="utf-8") as f:
    json.dump(cleaned, f, indent=2)

logger.success(f"Cleaned JSON saved to {EXT_DATA_DIR}.")
