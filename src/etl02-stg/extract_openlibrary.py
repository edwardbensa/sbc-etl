"""Extract Open Library data"""

# Imports
import os
from pathlib import Path
import duckdb
from loguru import logger
from src.config import EXT_DATA_DIR
from src.utils.ops_misc import create_tables


# Make directory and database
EXT_DIR = "/Volumes/Games/data"
os.makedirs(EXT_DIR, exist_ok=True)
os.makedirs(EXT_DATA_DIR, exist_ok=True)
con = duckdb.connect(Path(EXT_DIR) / "openlibrary.duckdb")
RL_PATH = Path(EXT_DIR) / "ol_dump_reading-log_2026-01-31.txt.gz"
RW_PATH = Path(EXT_DIR) / "ol_dump_works_2026-01-31.txt.gz"
RE_PATH = Path(EXT_DIR) / "ol_dump_editions_2026-01-31.txt.gz"
RA_PATH = Path(EXT_DIR) / "ol_dump_authors_2026-01-31.txt.gz"
THRESHOLD = 250


# Queries
queries = {
    "raw_rl": f"""
        CREATE OR REPLACE TABLE raw_rl AS
        SELECT
            col1 AS work,
            col2 AS edition,
            col3 AS status,
            col4 AS date
        FROM read_csv(
            '{RL_PATH}',
            delim='\t',
            quote=NULL,
            escape=NULL,
            header=FALSE,
            auto_detect=FALSE,
            columns={{
                'col1': 'TEXT',
                'col2': 'TEXT',
                'col3': 'TEXT',
                'col4': 'TEXT'
            }},
            compression='gzip',
            ignore_errors=TRUE,
            nullstr=''
        )
        """,
    "popular_works": f"""
        CREATE OR REPLACE TABLE popular_works AS
        WITH extracted AS (
            SELECT
                split_part(work, '/', 3) AS work_id
            FROM raw_rl
            WHERE work LIKE '/works/%'
        )
        SELECT work_id, COUNT(*) AS count
        FROM extracted
        WHERE work_id IS NOT NULL
        GROUP BY work_id
        HAVING COUNT(*) > {THRESHOLD};
        """,
    "drop_raw_rl": """DROP TABLE IF EXISTS raw_rl;""",
    "raw_works": f"""
        CREATE OR REPLACE TABLE raw_works AS
        SELECT
            col1 AS type,
            col2 AS work_id,
            col3 AS last_modified,
            col4 AS revision,
            col5 AS data
        FROM read_csv(
            '{RW_PATH}',
            delim='\t',
            quote=NULL,
            escape=NULL,
            header=FALSE,
            auto_detect=FALSE,
            columns={{
                'col1': 'TEXT',
                'col2': 'TEXT',
                'col3': 'TEXT',
                'col4': 'TEXT',
                'col5': 'TEXT'
            }},
            compression='gzip',
            ignore_errors=TRUE,
            nullstr=''
        )
        """,
    "works": """
        CREATE OR REPLACE TABLE works AS
        SELECT
            json_extract_string(data, '$.key') AS work_id,
            json_extract_string(data, '$.title') AS title,
            json_extract(data, '$.description') AS description,
            json_extract(data, '$.subjects') AS subjects,
            json_extract_string(data, '$.first_publish_date') AS first_publish_date,
            json_extract(data, '$.authors') AS authors,
            json_extract(data, '$.covers') AS covers,
        FROM raw_works
        JOIN popular_works pw
            ON replace(json_extract_string(data, '$.key'), '/works/', '') = pw.work_id 
        WHERE json_extract_string(data, '$.type.key') = '/type/work';
        """,
    "drop_raw_works": """DROP TABLE IF EXISTS raw_works;""",
    "raw_editions": f"""
        CREATE OR REPLACE TABLE raw_editions AS
        SELECT
            col1 AS type,
            col2 AS edition_id,
            col3 AS revision,
            col4 AS last_modified,
            col5 AS data
        FROM read_csv(
            '{RE_PATH}',
            delim='\t',
            quote=NULL,
            escape=NULL,
            header=FALSE,
            auto_detect=FALSE,
            columns={{
                'col1': 'TEXT',
                'col2': 'TEXT',
                'col3': 'TEXT',
                'col4': 'TEXT',
                'col5': 'TEXT'
            }},
            compression='gzip',
            ignore_errors=TRUE,
            nullstr=''
        )
        """,
    "editions": """
        WITH parsed AS (
            SELECT
                json_extract_string(data, '$.key') AS edition_id,
                replace(json_extract_string(data, '$.works[0].key'), '/works/', '') AS work_id,
                data
            FROM raw_editions
        )
        CREATE OR REPLACE TABLE editions AS
        SELECT
            edition_id,
            work_id,
            json_extract_string(data, '$.title') AS title,
            json_extract(data, '$.isbn_10') AS isbn_10,
            json_extract(data, '$.isbn_13') AS isbn_13,
            json_extract(data, '$.identifiers') AS identifiers,
            json_extract_string(data, '$.publish_date') AS publish_date,
            json_extract(data, '$.publishers') AS publishers,
            json_extract(data, '$.number_of_pages') AS page_count,
            json_extract(data, '$.languages') AS languages,
            json_extract_string(data, '$.physical_format') AS format,
            json_extract(data, '$.contributors') AS contributors,
            json_extract(data, '$.covers') AS covers
        FROM parsed
        JOIN popular_works pw USING (work_id);
        """,
    "drop_raw_editions": """DROP TABLE IF EXISTS raw_editions;""",
    "raw_authors": f"""
        CREATE OR REPLACE TABLE raw_authors AS
        SELECT
            col1 AS type,
            col2 AS author_id,
            col3 AS revision,
            col4 AS last_modified,
            col5 AS data
        FROM read_csv(
            '{RA_PATH}',
            delim='\t',
            quote=NULL,
            escape=NULL,
            header=FALSE,
            auto_detect=FALSE,
            columns={{
                'col1': 'TEXT',
                'col2': 'TEXT',
                'col3': 'TEXT',
                'col4': 'TEXT',
                'col5': 'TEXT'
            }},
            compression='gzip',
            ignore_errors=TRUE,
            nullstr=''
        )
        """,
    }


# Drop existing tables
tables = con.execute("""
                     SELECT table_name
                     FROM information_schema.tables
                     WHERE table_schema = 'main'
                     """).fetchall()
for (table,) in tables:
    con.execute(f"DROP TABLE {table}")

# Create tables
logger.info("Creating tables...")
create_tables(con, queries)

con.close()
