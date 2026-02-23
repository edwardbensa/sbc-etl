import duckdb
from src.config import EXT_DATA_DIR

def export_sqlite_to_json(sqlite_path, json_path):
    con = duckdb.connect()

    con.execute(f"""
        COPY (
            SELECT
                idx,
                isbn,
                type,
                ol_eid,
                ol_wid,
                json_extract(result_json, '$') AS result
            FROM sqlite_scan('{sqlite_path}', 'google_books')
            ORDER BY idx
        )
        TO '{json_path}'
        (FORMAT JSON);
    """)

    con.close()

db_path = EXT_DATA_DIR / "googlebooks.db"
output_path = EXT_DATA_DIR / "gb_raw.json"


export_sqlite_to_json(db_path, output_path)
