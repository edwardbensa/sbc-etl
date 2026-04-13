"""Generate books and book_versions json files from Open Library and Google Books data"""

# Imports
import json
from src.config import EXT_DATA_DIR
from src.utils.parsers import to_datetime

def normalise_gb(raw_entry):
    "Normalise Google Books document."
    item = raw_entry["result"]
    if not item:
        return None  # no data from Google Books

    info = item.get("volumeInfo", {})
    identifiers = info.get("industryIdentifiers", [])

    isbn_10 = None
    isbn_13 = None
    for ident in identifiers:
        if ident["type"] == "ISBN_10":
            isbn_10 = ident["identifier"]
        elif ident["type"] == "ISBN_13":
            isbn_13 = ident["identifier"]

    return {
        "ol_eid": raw_entry["ol_eid"],
        "ol_wid": raw_entry["ol_wid"],
        "isbn_10": isbn_10,
        "isbn_13": isbn_13,
        "title": info.get("title"),
        "subtitle": info.get("subtitle"),
        "authors": info.get("authors", []),
        "publisher": info.get("publisher"),
        "published_date": to_datetime(info.get("publishedDate"), verbose=False,
                                      soft_fail=True, isofmt=True),
        "page_count": info.get("pageCount"),
        "description": info.get("description"),
        "categories": info.get("categories", []),
        "language": info.get("language"),
        "cover_url": info.get("imageLinks", {}).get("thumbnail")
    }

with open(EXT_DATA_DIR / "gb_raw.json", "r", encoding="utf-8") as f:
    raw = json.load(f)

processed = [normalise_gb(doc) for doc in raw]
processed = [doc for doc in processed if doc is not None]

# Books
books = []

for entry in processed:
    wid = entry["ol_wid"]
    if wid not in books:
        books[wid] = {
            "book_id": wid,
            "title": entry["title"],
            "authors": entry["authors"],
            "description": entry["description"],
            "categories": entry["categories"],
            "first_publication_date": entry["published_date"],
            "series": None,
            "series_index": None,
            "tags": [],
            "awards": [],
            "contributors": [],
        }

# Book Versions
versions = []

for entry in processed:
    version = {
        "version_id": entry["ol_eid"],  # or uuid
        "book_id": entry["ol_wid"],
        "isbn_13": entry["isbn_13"],
        "isbn_10": entry["isbn_10"],
        "publisher": entry["publisher"],
        "release_date": entry["published_date"],
        "page_count": entry["page_count"],
        "language": entry["language"],
        "cover_url": entry["cover_url"],
        "format": None,   # infer later
        "edition": None,  # infer later
    }
    versions.append(version)

# Save books and versions
with open(EXT_DATA_DIR / "books.json", "w", encoding="utf-8") as f:
    json.dump(books, f)
with open(EXT_DATA_DIR / "book_versions.json", "w", encoding="utf-8") as f:
    json.dump(versions, f)
