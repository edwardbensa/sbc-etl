"""Process ISNI data from jsonld gzip to parquet."""

# Imports
import os
import re
import ast
import gzip
import json
import time
from pathlib import Path
from loguru import logger
import polars as pl
from src.config import DATA_DIR


class ISNIProcessor:
    def __init__(self, input_path: Path):
        self.input_path = input_path
        self.ndjson_path = input_path.with_suffix("").with_suffix(".ndjson")
        self.parquet_path = input_path.with_suffix("").with_suffix(".parquet")

    def convert(self):
        logger.info(f"Converting jsonld gzip to ndjson...")
        with gzip.open(self.input_path, "rt", encoding="utf-8", errors="replace") as f_in, \
            open(self.ndjson_path, "w", encoding="utf-8") as f_out:

            for line in f_in:
                line = line.replace("\x1e", "")
                line = line.strip()

                # skip array delimiters
                if line in ("[", "]"):
                    continue

                # remove trailing comma
                if line.endswith(","):
                    line = line[:-1]

                if line:
                    f_out.write(line + "\n")

        logger.info(f"Conversion complete: {self.ndjson_path}")

    def fix_list_string(self, s) -> list:
        if s is None:
            return []
        
        # If s is already a list, return it
        if isinstance(s, list):
            return s
        
        # Remove newlines
        s = s.replace("\n", " ")

        # Insert commas between adjacent quoted strings
        # pattern: 'xxx' 'yyy' → 'xxx', 'yyy'
        s = re.sub(r"'(\s*)'", "', '", s)

        # Remove empty quoted strings: "" → (removed)
        s = re.sub(r'""', '', s)

        # Convert to list
        lst = s.strip()
        try:
            lst = ast.literal_eval(lst)
        except (json.JSONDecodeError, ValueError) as e:
            logger.error(f"Failed to parse: {lst} | Error: {e}")
            lst = [lst]  # If parsing fails, wrap the string in a list

        return lst

    def process(self, batch_size: int = 1000):
        logger.info(f"Processing ndjson to parquet...")
        lf = (
            pl.scan_ndjson(self.ndjson_path, infer_schema_length=batch_size)
            .explode("@graph")
            .select("@graph")
            .unnest("@graph")
        )
        lf = (
            lf
            .filter(pl.col("@type") == "schema:Person")
            .with_columns(pl.col("@id").str.replace("https://isni.org/isni/", "").alias("isni"))
            .select(["isni", "schema:alternateName", "schema:birthDate", "schema:deathDate"])
        )
        lf = lf.rename({
            "schema:alternateName": "names",
            "schema:birthDate": "birth_year",
            "schema:deathDate": "death_year"
        })

        lf.sink_parquet(self.parquet_path)
        logger.info(f"Processing complete: {self.parquet_path}")

    def run(self):
        start = time.time()
        self.convert()
        self.process()

        # Process names
        logger.info(f"Post-processing names column...")
        df = pl.read_parquet(self.parquet_path)
        names = df.select("names").to_series().to_list()
        names = [self.fix_list_string(str(name)) for name in names]
        df = (
            df
            .drop("names")
            .with_columns(pl.Series("names", names))
        )

        os.remove(self.ndjson_path)
        end = time.time()
        logger.success(f"Pipeline complete. Runtime: {end - start:.2f} seconds")


processor = ISNIProcessor(DATA_DIR / "ISNI_persons.jsonld.gz")
processor.run()
