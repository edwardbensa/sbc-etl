"""Collection specific transformation functions."""

# Imports
from datetime import datetime, timezone
from src.utils.security import encrypt_pii, hash_password, latest_key_version
from src.utils.lookups import resolve_lookup
from src.utils.parsers import to_int, to_float, to_array, make_subdocuments
from .field_funcs import generate_image_url, add_read_details


# COLLECTION TRANSFORM FUNC
def transform_collection(collection: str, doc, *, context):
    """Transforms a selected collection document to the desired structure."""
    lookups = context["lookups"]
    sbr = context["subdoc_registry"]

    # Find books if selected collection is books_series
    if collection == "books_series":
        series_books = [b for b in context["books"] if b["series"] == doc.get("name")]
        series_books = sorted(series_books, key=lambda b: b["series_index"])

    # Modify doc if collection is user_reads
    if collection == "user_reads":
        book_versions = context["book_versions"]
        doc = add_read_details(doc, book_versions)

    key_version = latest_key_version

    transforms = {
        "books": {
            "_id": doc.get("_id"),
            "title": str(doc.get("title")),
            "author": make_subdocuments(doc.get("author"), "creators", sbr, ','),
            "genre": to_array(doc.get("genre")),
            "series": resolve_lookup('book_series', doc.get("series"), lookups),
            "series_idx": to_int(doc.get("series_index")),
            "description": doc.get("description"),
            "first_publication_date": doc.get("first_publication_date"),
            "contributors": make_subdocuments(doc.get("contributors"), "creators", sbr, ','),
            "awards": make_subdocuments(doc.get("awards"), "awards", sbr, '|'),
            "tags": to_array(doc.get("tags")),
            "date_added": doc.get("date_added")
        },
        "book_versions": {
            "_id": doc.get("_id"),
            "book_id": resolve_lookup('books', doc.get("book_id"), lookups),
            "title": doc.get("title"),
            "isbn_13": to_int(doc.get("isbn_13")),
            "asin": doc.get("asin"),
            "format": doc.get("format"),
            "edition": doc.get("edition"),
            "release_date": doc.get("release_date"),
            "page_count": to_int(doc.get("page_count")),
            "length_hours": to_float(doc.get("length")),
            "description": doc.get("description"),
            "publisher": resolve_lookup('publishers', doc.get("publisher"), lookups),
            "language": doc.get("language"),
            "translator": make_subdocuments(doc.get("translator"), "creators", sbr, ','),
            "narrator": make_subdocuments(doc.get("narrator"), "creators", sbr, ','),
            "illustrator": make_subdocuments(doc.get("illustrator"), "creators", sbr, ','),
            "editors": make_subdocuments(doc.get("editors"), "creators", sbr, ','),
            "cover_artist": make_subdocuments(doc.get("cover_artist"), "creators", sbr,','),
            "cover_url": generate_image_url(doc, doc.get("cover_url"), "cover", "covers"),
            "date_added": doc.get("date_added")
        },
        "book_series": {
            "_id": doc.get("_id"),
            "name": doc.get("name"),
            "books": [{"idx": to_int(b["series_index"]), "_id": b["_id"]} for b in series_books],
            "date_added": doc.get("date_added")
        },
        "club_members": {
            "_id": doc.get("_id"),
            "club_id": lookups["clubs"].get(doc.get("club_id")),
            "user_id": lookups["users"].get(doc.get("user_id")),
            "role": doc.get("role"),
            "date_joined": doc.get("date_joined"),
            "is_active": doc.get("is_active") == "TRUE",
        },
        "club_member_reads": {
            "_id": doc.get("_id"),
            "club_id": lookups["clubs"].get(doc.get("club_id")),
            "user_id": lookups["users"].get(doc.get("user_id")),
            "book_id": lookups["books"].get(doc.get("book_id")),
            "period_id": lookups["club_reading_periods"].get(doc.get("period_id"))["_id"],
            "read_date": doc.get("read_date"),
            "timestamp": str(datetime.now(timezone.utc))
        },
        "club_period_books": {
            "_id": doc.get("_id"),
            "club_id": lookups["clubs"].get(doc.get("club_id")),
            "book_id": lookups["books"].get(doc.get("book_id")),
            "period": lookups["club_reading_periods"].get(doc.get("period_id")),
            "period_startdate": doc.get("period_startdate"),
            "period_enddate": doc.get("period_enddate"),
            "selected_by": lookups["users"].get(doc.get("selected_by")),
            "selection_method": doc.get("selection_method"),
            "votes": make_subdocuments(doc.get("votes"), "votes", sbr, ";"),
            "votes_startdate": doc.get("votes_startdate"),
            "votes_enddate": doc.get("votes_enddate"),
            "selection_status": doc.get("selection_status"),
            "date_added": str(datetime.now(timezone.utc))
        },
        "club_reading_periods": {
            "_id": doc.get("_id"),
            "club_id": lookups["clubs"].get(doc.get("club_id")),
            "name": doc.get("name"),
            "description": doc.get("description"),
            "startdate": doc.get("startdate"),
            "enddate": doc.get("enddate"),
            "status": doc.get("period_status"),
            "max_books": to_int(doc.get("max_books")),
            "created_by": lookups["users"].get(doc.get("created_by")),
            "date_added": str(datetime.now(timezone.utc))
        },
        "club_discussions": {
            "_id": doc.get("_id"),
            "club_id": lookups["clubs"].get(doc.get("club_id")),
            "topic_name": doc.get("topic_name"),
            "topic_description": doc.get("topic_description"),
            "created_by": lookups["users"].get(doc.get("created_by")),
            "timestamp": doc.get("timestamp"),
            "comments": make_subdocuments(doc.get("comments"), "club_discussions", sbr, "|"),
            "book_reference": lookups["books"].get(doc.get("book_reference"))
        },
        "club_events": {
            "_id": doc.get("_id"),
            "club_id": lookups["clubs"].get(doc.get("club_id")),
            "name": doc.get("name"),
            "description": doc.get("description"),
            "type": doc.get("type"),
            "startdate": doc.get("startdate"),
            "enddate": doc.get("enddate"),
            "status": doc.get("status"),
            "created_by": lookups["users"].get(doc.get("created_by")),
            "date_added": str(datetime.now(timezone.utc))
        },
        "club_event_types": {
            "_id": doc.get("et_id"),
            "name": doc.get("name"),
            "category": doc.get("category"),
            "description": doc.get("description"),
        },
        "club_event_statuses": {
            "_id": doc.get("es_id"),
            "name": doc.get("name"),
            "description": doc.get("description"),
        },
        "club_badges": {
            "_id": doc.get("_id"),
            "name": doc.get("name"),
            "category": doc.get("category"),
            "tiers": make_subdocuments(doc.get("tiers"), "tiers", sbr, "|"),
            "description": doc.get("description"),
            "date_added": str(datetime.now(timezone.utc))
        },
        "clubs": {
            "_id": doc.get("_id"),
            "handle": doc.get("handle"),
            "name": doc.get("name"),
            "creationdate": doc.get("creationdate"),
            "preferred_genres": to_array(doc.get("preferred_genres")),
            "description": doc.get("description"),
            "visibility": doc.get("visibility"),
            "rules": doc.get("rules"),
            "moderators": [lookups["users"].get(user) for user in to_array(doc.get("moderators"))],
            "badges": make_subdocuments(doc.get("badges"), "club_badges", sbr, '|'),
            "member_permissions": to_array(doc.get("member_permissions")),
            "join_requests": make_subdocuments(doc.get("join_requests"), "join_requests", sbr, ";"),
            "created_by": lookups["users"].get(doc.get("created_by")),
        },
        "user_reads": {
            "_id": doc.get("_id"),
            "user_id": resolve_lookup('users', doc.get("user_id"), lookups),
            "version_id": resolve_lookup('book_versions', doc.get("version_id"), lookups),
            "rstatus": resolve_lookup('read_statuses', doc.get("rstatus_id"), lookups),
            "reading_log": make_subdocuments(doc.get("reading_log"), 'reading_log', sbr, ','),
            "date_started": doc.get("date_started"),
            "date_completed": doc.get("date_completed"),
            "days_to_read": doc.get("days_to_read"),
            "pages_per_day": doc.get("pages_per_day"),
            "hours_per_day": doc.get("hours_per_day"),
            "rating": None if doc.get("rating") == "" else int(doc.get("rating")),
            "notes": doc.get("notes"),
        },
        "user_roles": {
            "_id": doc.get("role_id"),
            "name": doc.get("name"),
            "permissions": to_array(doc.get("permissions")),
            "description": doc.get("description"),
            "date_added": str(datetime.now(timezone.utc))
        },
        "user_badges": {
            "_id": doc.get("_id"),
            "name": doc.get("name"),
            "category": doc.get("category"),
            "tiers": make_subdocuments( doc.get("tiers"), "tiers", sbr, "|"),
            "description": doc.get("description"),
            "date_added": str(datetime.now(timezone.utc))
        },
        "user_permissions": {
            "_id": doc.get("permission_id"),
            "name": doc.get("name"),
            "description": doc.get("description"),
        },
        "users": {
            "_id": doc.get("_id"),
            "user_id": doc.get("user_id"),
            "handle": doc.get("handle"),
            "firstname": doc.get("firstname"),
            "lastname": doc.get("lastname"),
            "email_address": encrypt_pii(doc.get("email_address"), version=key_version),
            "password": hash_password(doc.get("password")),
            "dob": encrypt_pii(doc.get("dob"), version=key_version),
            "gender": encrypt_pii(doc.get("gender"), version=key_version),
            "city": encrypt_pii(doc.get("city"), version=key_version),
            "state": encrypt_pii(doc.get("state"), version=key_version),
            "country": encrypt_pii(doc.get("country"), version=key_version),
            "bio": doc.get("bio"),
            "reading_goal": make_subdocuments(doc.get("reading_goal"), 'reading_goal', sbr, '|'),
            "badges": make_subdocuments(doc.get("badges"), "user_badges", sbr, '|'),
            "preferred_genres": to_array(doc.get("preferred_genres")),
            "forbidden_genres": to_array(doc.get("forbidden_genres")),
            "clubs": make_subdocuments(doc.get("clubs"), 'clubs', sbr, '|'),
            "date_joined": doc.get("date_joined"),
            "last_active_date": doc.get("last_active_date"),
            "is_admin": bool(doc.get("is_admin", False)),
            "key_version": key_version
        },
        "creators": {
            "_id": doc.get("_id"),
            "creator_id": doc.get("creator_id"),
            "firstname": doc.get("firstname"),
            "lastname": doc.get("lastname"),
            "bio": doc.get("bio"),
            "website": doc.get("website"),
            "roles": to_array(doc.get("roles")),
            "date_added": str(datetime.now(timezone.utc))
        },
        "creator_roles": {
            "_id": doc.get("cr_id"),
            "name": doc.get("name"),
        },
        "awards": {
            "_id": doc.get("_id"),
            "name": doc.get("name"),
            "org": doc.get("org"),
            "description": doc.get("description"),
            "website": doc.get("website"),
            "categories": to_array(doc.get("categories")),
            "statuses": to_array(doc.get("statuses")),
            "year_started": to_int(doc.get("year_started")),
            "year_ended": to_int(doc.get("year_ended"))
        },
        "tags": {
            "_id": doc.get("_id"),
            "name": doc.get("name"),
        },
        "genres": {
            "_id": doc.get("_id"),
            "name": doc.get("name"),
        },
        "publishers": {
            "_id": doc.get("_id"),
            "name": doc.get("name"),
            "description": doc.get("description"),
            "url": doc.get("url"),
        },
        "formats": {
            "_id": doc.get("format_id"),
            "name": doc.get("name"),
        },
        "languages": {
            "_id": doc.get("language_id"),
            "name": doc.get("name"),
            "code":	doc.get("code"),
            "class": doc.get("class"),
        },
        "countries": {
            "_id": doc.get("country_id"),
            "name": doc.get("name"),
            "continent": doc.get("continent"),
        },
        "read_statuses": {
            "_id": doc.get("rstatus_id"),
            "name": doc.get("name"),
        },
    }

    return transforms[collection]
