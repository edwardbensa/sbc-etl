"""Extract Open Library data"""

# Imports
import json
import polars as pl
from loguru import logger
from src.config import EXT_DATA_DIR, EXTERNAL_DIR


# Load selected Open Library work ids
with open(EXT_DATA_DIR / "_config/selected_ol_works.json", "r", encoding="utf-8") as f:
    selected_ids = json.load(f)


# Filter OL editions
logger.info("Selecting Open Library editions...")
ol_editions = (
    pl.read_parquet(EXTERNAL_DIR / "ol_dump_editions_2026-01-31.parquet")
    .filter(pl.col("work_id").is_in(selected_ids))
    .rename({"id": "edition_id"})
    .to_dicts()
    )
ol_editions = [{"idx": i, **doc} for i, doc in enumerate(ol_editions)]

with open(EXT_DATA_DIR / "ol_editions.json", "w", encoding="utf-8") as f:
    json.dump(ol_editions, f, indent=2)
logger.success("Selected Open Library editions saved as JSON.")


# Filter OL works
logger.info("Selecting Open Library works...")
ol_authors = pl.read_parquet(EXTERNAL_DIR / "ol_dump_authors_2026-01-31.parquet")
ol_works = (
    pl.read_parquet(EXTERNAL_DIR / "ol_dump_works_2026-01-31.parquet")
    .filter(pl.col("id").is_in(selected_ids))
    .rename({"authors": "author_ids", "id": "work_id"})
    .with_row_index("idx")
    .explode("author_ids")
    .join(ol_authors, left_on="author_ids", right_on="id", how="left")
    .group_by("idx")
    .agg(
        pl.col("work_id"),
        pl.col("title"),
        pl.col("author_ids"),
        pl.col("name").alias("authors"),
        pl.col("description"),
        pl.col("subjects"),
        pl.col("first_publish_date"),
    )
    .drop("idx")
    .with_columns(
        pl.col("work_id").list.first(),
        pl.col("title").list.first(),
        pl.col("description").list.first(),
        pl.col("first_publish_date").list.first()
    )
    .to_dicts()
)
ol_works = [{"idx": i, **doc} for i, doc in enumerate(ol_works)]
for doc in ol_works:
    doc["subjects"] = sorted({i for sub in doc["subjects"] if sub for i in sub})

with open(EXT_DATA_DIR / "ol_works.json", "w", encoding="utf-8") as f:
    json.dump(ol_works, f, indent=2)
logger.success("Selected Open Library works saved as JSON.")
