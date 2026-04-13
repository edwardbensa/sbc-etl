"""Staging DB -> main DB data transformation utility functions."""

# Imports
import os
import re
import json
from loguru import logger
from src.config import STAGING_COLL_DIR, MAIN_COLL_DIR
from src.utils.lookups import resolve_lookup, resolve_creator, resolve_awards, load_lookup_maps
from src.utils.parsers import to_int, clean_document, safe_value
from .collection_funcs import transform_map


# LOOKUP DATA AND SUBDOCUMENT REGISTRY

def build_registries(db):
    """
    Returns lookup data for _id reference
    and subdocument registry for parsing flat fields.
    """

    lookup_registry = {
        "creators": {"field": "creator_id", "get": ["_id", "firstname", "lastname"]},
        "book_series": {"field": "name", "get": ["_id", "name"]},
        "awards": {"field": 'award_id', "get": "_id"},
        "publishers": {"field": "name", "get": ["_id", "name"]},
        "books": {"field": "book_id", "get": "_id"},
        "users": {"field": "user_id", "get": "_id"},
        "clubs": {"field": "club_id", "get": "_id"},
        "club_reading_periods": {"field": "period_id", "get": ["_id", "name"]},
        "genres": {"field": "name", "get": ["_id", "name"]},
        "club_badges": {"field": "name", "get": ["_id", "name"]},
        "user_badges": {"field": "name", "get": ["_id", "name"]},
        "book_versions": {"field": 'version_id', "get": "_id"},
        "read_statuses": {"field": 'rstatus_id', "get": "name"},
    }

    logger.info("Building in-memory lookup maps from staging database...")
    lookup_map = load_lookup_maps(db, lookup_registry)

    subdocument_registry = {
        "creators": {
            "pattern": None,
            "transform": lambda name: resolve_creator(name.strip(), lookup_map)
        },
        "awards": {
            "pattern": re.compile(
                r"award_id:\s*(\w+);\s*"
                r"award_name:\s*(.*?);\s*"
                r"award_category:\s*(.*?);\s*"
                r"year:\s*(\d{4});\s*"
                r"award_status:\s*(\w+)"
            ),
            "transform": lambda match: resolve_awards(match, lookup_map)
        },
        "votes": {
            "pattern": re.compile(r"user_id:\s*(\w+),\s*vote_date:\s*(\d{4}-\d{2}-\d{2})"),
            "transform": lambda match: {
                "user_id": lookup_map["users"].get(match.group(1)),
                "timestamp": match.group(2)
            }
        },
        "club_discussions": {
            "pattern": re.compile(
                r"user_id:\s*(\w+);\s*comment:\s*(.+?);\s*timestamp:\s*(\d{4}-\d{2}-\d{2} \d{2}:\d{2})" # pylint: disable=C0301
            ),
            "transform": lambda match: {
                "user_id": lookup_map["users"].get(match.group(1)),
                "comment": match.group(2).strip(),
                "timestamp": match.group(3)
            }
        },
        "club_genres": {
            "pattern": None,
            "transform": lambda genre_name: lookup_map["genres"].get(genre_name.strip())
        },
        "join_requests": {
            "pattern": re.compile(r"user_id:\s*(\w+),\s*timestamp:\s*(\d{4}-\d{2}-\d{2})"),
            "transform": lambda match: {
                "user_id": lookup_map["users"].get(match.group(1)),
                "timestamp": match.group(2)
            }
        },
        "club_badges": {
            "pattern": re.compile(r"badge:\s*(.+?),\s*timestamp:\s*(\d{4}-\d{2}-\d{2})"),
            "transform": lambda match: {
                **resolve_lookup("club_badges", match.group(1), lookup_map), # type: ignore
                "timestamp": match.group(2)
            }
        },
        'reading_log': {
            'pattern': re.compile(r'(.+):\s*(\d{4}-\d{2}-\d{2}(?: \d{2}:\d{2}:\d{2})?)'),
            'transform': lambda match: {
                "rstatus": resolve_lookup('read_statuses', match.group(1), lookup_map),
                "timestamp": match.group(2)
            }
        },
        'reading_goal': {
            'pattern': re.compile(r'year:\s*(\d+),\s*goal:\s*(\d+)'),
            'transform': lambda match: {
                "year": to_int(match.group(1)),
                "goal": to_int(match.group(2))
            }
        },
        'user_badges': {
            'pattern': re.compile(r'badge:\s*(.+?),\s*timestamp:\s*(\d{4}-\d{2}-\d{2})'),
            'transform': lambda match: {
                **resolve_lookup('user_badges', match.group(1), lookup_map), # type: ignore
                "timestamp": match.group(2)
            }
        },
        'preferred_genres': {
            'pattern': None,
            'transform': lambda genre_name: resolve_lookup('genres', genre_name, lookup_map)
        },
        "clubs": {
            "pattern": re.compile(
                r"_id:\s*(\w+),\s*role:\s*(\w+),\s*joined:\s*(\d{4}-\d{2}-\d{2})"
            ),
            "transform": lambda match: {
                "_id": lookup_map["clubs"].get(match.group(1)),
                "role": match.group(2)
            }
        },
        "tiers": {
            "pattern": re.compile(r"name:\s*(.*?),\s*threshold:\s*(\d+),\s*message:\s*(.*)"),
            "transform": lambda match: {
                "name": match.group(1).strip(),
                "threshold": int(match.group(2)),
                "message": match.group(3).strip()
            }
        }
    }

    return lookup_map, subdocument_registry


# GENERAL FUNCTIONS

def transform_collection(collection_name: str, transform_func, *, context=None):
    """
    Loads a raw JSON collection, transforms each document,
    and writes the result to MAIN_COLL_DIR.
    Assumes _id is already present in the input.
    """
    input_path = os.path.join(STAGING_COLL_DIR, f"{collection_name}.json")
    output_path = os.path.join(MAIN_COLL_DIR, f"{collection_name}.json")

    try:
        with open(input_path, encoding="utf-8") as f:
            raw_docs = json.load(f)

        transformed = []
        removed_keys = []
        for doc in raw_docs:
            clean_doc, removed = clean_document(transform_func(doc, context=context))
            clean_doc = safe_value(clean_doc)
            transformed.append(clean_doc)
            removed_keys.extend(removed)

        counts = {item: removed_keys.count(item) for item in sorted(set(removed_keys))}
        if counts != {}:
            logger.warning(f"The following keys were removed: {counts}")

        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(transformed, f, ensure_ascii=False, indent=2)

        logger.info(f"Transformed {len(transformed)} records -> {output_path}")

    except FileNotFoundError:
        logger.warning(f"Raw JSON file not found: {input_path}")
    except (KeyError, TypeError, ValueError) as e:
        logger.error(f"Error transforming '{collection_name}': {e}")


# TRANSFORM MAP

TRANSFORM_MAP = transform_map
