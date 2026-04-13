"""Extract Open Library data"""

# Imports
import os
import json
import duckdb
from loguru import logger
from src.config import EXT_DATA_DIR, EXTERNAL_DIR
from ._utils.transform_utils import fetch_transform


# Make directory and database
os.makedirs(EXT_DATA_DIR, exist_ok=True)
con = duckdb.connect(EXTERNAL_DIR / "openlibrary.duckdb")

# Write JSONs
for table in ["popular_works", "works", "editions"]:
    logger.info(f"Writing '{table}' JSON...")
    documents = fetch_transform(con, table)
    with open(EXT_DATA_DIR / f"ol_{table}.json", "w", encoding="utf-8") as f:
        json.dump(documents, f, indent=2)

con.close()
