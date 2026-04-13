"""Extraction relation database functions"""

# Imports
import json
from loguru import logger
from src.utils.parsers import safe_load, split_str, to_int, to_datetime, clean_documents


def create_tables(connection, queries):
    """Generic table creation function."""
    counts = []
    for table_name, query in queries.items():
        if str(table_name).startswith("drop_"):
            logger.warning(f"Dropping '{table_name[5:]}' table...")
            connection.execute(query)
            logger.info(f"Dropped '{table_name[5:]}' table.")
        else:
            logger.info(f"Creating '{table_name}' table...")
            result = connection.execute(query).df()
            count = int(result.loc[0, "Count"])
            logger.info(f"{count} rows created for '{table_name}' table.")
            counts.append({"table_name": table_name, "n_rows": count})

    return counts

def fetch_table(connection, table_name):
    """Generic table fetch function."""
    return connection.execute(f"SELECT * FROM {table_name}").df()

def extract_author_ids(works_file, editions_file):
    ids = set()

    # Works authors
    with open(works_file, "r", encoding="utf-8") as f:
        works = json.load(f)
    for record in works:
        authors = record.get("authors")
        if isinstance(authors, list):
            for a in authors:
                if isinstance(a, dict):
                    key = a.get("author", {}).get("key")
                    if key:
                        ids.add(key.replace("/authors/", ""))

    # Edition contributors
    with open(editions_file, "r", encoding="utf-8") as f:
        editions = json.load(f)
    for record in editions:
        contributors = record.get("contributors")
        if isinstance(contributors, list):
            for c in contributors:
                if isinstance(c, dict):
                    key = c.get("key") or c.get("author", {}).get("key")
                    if key:
                        ids.add(key.replace("/authors/", ""))

    return ids

def normalise_author(a):
    data = json.loads(a["data"])
    return {
        "author_id": data.get("key"),
        "name": data.get("name"),
        "bio": (
            data["bio"]["value"]
            if isinstance(data.get("bio"), dict)
            else data.get("bio")
        ),
        "links": data.get("links"),
        "photos": data.get("photos"),
    }


def transform_work(doc: dict):
    """Transform works document."""
    new_doc = safe_load(doc)
    if not isinstance(new_doc, dict):
        return new_doc

    transforms = {
        "work_id": lambda v: split_str(v, '/', -1),
        "description": lambda v: v["value"] if isinstance(v, dict) else v,
        "first_publish_date": lambda v: to_datetime(v, verbose=False, soft_fail=True, isofmt=True),
        "authors": lambda v: [split_str(i["author"]["key"], '/', -1) for i in v]
    }

    for k, v in list(new_doc.items()):
        if v is not None:
            transform = transforms.get(k)
            if transform:
                try:
                    new_doc[k] = transform(v)
                except (TypeError, IndexError, KeyError):
                    new_doc[k] = v

    rename = {"authors": "author"}
    new_doc = {(rename.get(k, k)): v for k, v in new_doc.items()}

    return new_doc


def transform_edition(doc):
    """Transform editions document."""
    doc = safe_load(doc)
    if not isinstance(doc, dict):
        return doc

    transforms = {
        "edition_id": lambda v: split_str(v, '/', -1),
        "isbn_13": lambda v: v[0],
        "isbn_10": lambda v: v[0],
        "page_count": to_int,
        "languages": lambda v: split_str(v[0]["key"], '/', -1),
        "publishers": lambda v: v[0],
        "publish_date": lambda v: to_datetime(v, verbose=False, soft_fail=True, isofmt=True),
    }

    for k, v in list(doc.items()):
        if v is not None:
            transform = transforms.get(k)
            if transform:
                try:
                    doc[k] = transform(v)
                except (TypeError, IndexError, KeyError):
                    doc[k] = v

    rename = {
        "publishers": "publisher",
        "languages": "language"
    }
    new_doc = {(rename.get(k, k)): v for k, v in doc.items()}

    return new_doc

def fetch_transform(con, table_name):
    """Transform extracted documents."""
    # Fetch documents
    docs = clean_documents(fetch_table(con, table_name).to_dict(orient="records"))

    # Transform documents
    if table_name == "works":
        return [transform_work(doc) for doc in docs]
    if table_name == "editions":
        return [transform_edition(doc) for doc in docs]
    if table_name == "authors":
        return [normalise_author(doc) for doc in docs]

    logger.warning(f"No function for normalising '{table_name}' data. Skipping transformation.")
    return docs
