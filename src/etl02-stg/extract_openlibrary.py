"""Extract Open Library data"""

# Imports
import os
import json
from pathlib import Path
import duckdb
from loguru import logger
from src.config import EXT_DATA_DIR
from src.utils.parsers import clean_documents
from src.utils.ops_misc import fetch_table, normalise_documents


# Make directory and database
EXT_DIR = "/Volumes/Games/data"
os.makedirs(EXT_DIR, exist_ok=True)
os.makedirs(EXT_DATA_DIR, exist_ok=True)
con = duckdb.connect(Path(EXT_DIR) / "openlibrary.duckdb")

# Write JSONs
for table in ["popular_works", "works", "editions"]:
    logger.info(f"Writing '{table}' JSON...")
    documents = normalise_documents(
        docs=clean_documents(fetch_table(con, table).to_dict(orient="records")),
        table_name=table
        )
    with open(EXT_DATA_DIR / f"ol_{table}.json", "w", encoding="utf-8") as f:
        json.dump(documents, f, indent=2)

con.close()
