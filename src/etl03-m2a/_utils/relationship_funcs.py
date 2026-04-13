"""Custom relationship creation functions"""

# Imports
from loguru import logger


def badges_relationships(tx, docs: list, label="User"):
    """
    Create relationships between users/clubs and the badges they earn.
    Pruning old relationships to allow for badge removals/corrections.
    """
    if not docs:
        return

    if label not in ["User", "Club"]:
        raise ValueError("Label must be 'User' or 'Club'.")

    source_label = label
    target_label = "UserBadge" if label == "User" else "ClubBadge"
    updated_ids = [doc["_id"] for doc in docs]

    # Prune all HAS_BADGE relationships for updated nodes
    prune_query = f"""
    MATCH (source:{source_label})
    WHERE source._id IN $ids
    OPTIONAL MATCH (source)-[r:HAS_BADGE]->()
    DELETE r
    """
    tx.run(prune_query, ids=updated_ids)

    # Merge the current badge list
    rows = []
    for doc in docs:
        label_id = doc.get("_id")
        badges = doc.get("badges") or []
        timestamps = doc.get("badge_timestamps") or []
        for badge, earned_on in zip(badges, timestamps):
            rows.append({"label_id": label_id, "badge": badge, "earned_on": earned_on})

    if rows:
        merge_query = f"""
        UNWIND $rows AS row
        MATCH (a:{source_label} {{_id: row.label_id}})
        MATCH (b:{target_label} {{name: row.badge}})
        MERGE (a)-[rel:HAS_BADGE]->(b)
        SET rel.earnedOn = row.earned_on
        """
        tx.run(merge_query, rows=rows)

    logger.info(f"Refreshed {len(rows)} {source_label}-Badge relationships.")


def user_reads_relationships(tx, user_reads):
    """
    Create relationships between users and the books they read,
    using aggregated stats with pre-cleanup to handle status transitions
    """

    rel_map = {
        "DNF": "DID_NOT_FINISH", "Read": "HAS_READ", "Paused": "HAS_PAUSED",
        "Reading": "IS_READING", "To Read": "WANTS_TO_READ"
    }

    rows = []
    for doc in user_reads:
        rel_type = rel_map.get(doc.get("most_recent_rstatus"))
        if not rel_type:
            continue

        rows.append({**doc, "rel_type": rel_type})

    # Pre-cleanup existing status relationships for these specific user-version pairs
    cleanup_query = """
    UNWIND $rows AS row
    MATCH (u:User {_id: row.user_id})-[r:DID_NOT_FINISH|HAS_READ|HAS_PAUSED|IS_READING|WANTS_TO_READ]->(b:BookVersion {_id: row.version_id})
    DELETE r
    """
    tx.run(cleanup_query, rows=rows)

    # Merge new status relationship
    merge_query = """
    UNWIND $rows AS row
    MATCH (u:User {_id: row.user_id})
    MATCH (b:BookVersion {_id: row.version_id})
    CALL apoc.merge.relationship(u, row.rel_type, {}, {}, b) YIELD rel
    SET rel.most_recent_start   = row.most_recent_start,
        rel.most_recent_read    = row.most_recent_read,
        rel.most_recent_review  = row.most_recent_review,
        rel.read_count          = row.read_count,
        rel.avg_rating          = row.avg_rating,
        rel.avg_days_to_read    = row.avg_days_to_read,
        rel.avg_read_rate       = row.avg_read_rate
    """
    tx.run(merge_query, rows=rows)
    logger.info(f"Updated reading status for {len(rows)} User-BookVersion pairs.")


def book_awards_relationships(tx, updated_books, award_rows):
    """
    Create HAS_AWARD relationships between Book and Award labels.
    Prune and merge existing relationships to facilitate updates.
    """
    if not updated_books:
        return

    # Prune existing awards for the books in this batch
    updated_book_ids = [b["_id"] for b in updated_books]
    prune_query = """
    MATCH (b:Book)
    WHERE b._id IN $ids
    OPTIONAL MATCH (b)-[r:HAS_AWARD]->()
    DELETE r
    """
    tx.run(prune_query, ids=updated_book_ids)

    # Merge new award data
    if award_rows:
        merge_query = """
        UNWIND $rows AS row
        MATCH (b:Book {_id: row.book_id})
        MATCH (a:Award {_id: row.award_id})
        MERGE (b)-[rel:HAS_AWARD]->(a)
        SET rel.status = row.award_status,
            rel.year = row.award_year
            FOREACH (_ IN CASE WHEN row.award_category <> "" THEN [1] ELSE [] END |
                SET rel.category = row.award_category
            )
        """
        tx.run(merge_query, rows=award_rows)

    logger.info(f"Created or updated {len(updated_book_ids)} Book-Award relationships")


def club_book_relationships(tx, club_period_books):
    """
    Create SELECTED_FOR_PERIOD relationships between Club and Book.
    Refresh club selections by pruning specific club/book/period triples.
    """
    if not club_period_books:
        return

    # Prune triples found in the delta
    prune_rows = [{"club_id": r["club_id"], "book_id": r["book_id"], "period": r["period_name"]}
                  for r in club_period_books]
    prune_query = """
    UNWIND $rows AS row
    MATCH (c:Club {_id: row.club_id})-[r:SELECTED_FOR_PERIOD]->(b:Book {_id: row.book_id})
    WHERE r.period = row.period
    DELETE r
    """
    tx.run(prune_query, rows=prune_rows)

    # Merge only currently 'selected' books
    merge_rows = []
    for row in club_period_books:
        if row["selection_status"] == "selected":
            merge_rows.append({
                "club_id": row["club_id"], "book_id": row["book_id"],
                "period": row["period_name"], "startdate": row["period_startdate"],
                "enddate": row["period_enddate"], "selection_method": row["selection_method"]
            })

    if merge_rows:
        merge_query = """
        UNWIND $rows AS row
        MATCH (c:Club {_id: row.club_id})
        MATCH (b:Book {_id: row.book_id})
        MERGE (c)-[rel:SELECTED_FOR_PERIOD]->(b)
        SET rel.period = row.period, rel.startdate = row.startdate,
            rel.enddate = row.enddate, rel.selection_method = row.selection_method
        """
        tx.run(merge_query, rows=merge_rows)

    logger.info(f"Created or updated {len(prune_rows)} Club-Book relationships.")


# Relationship maps

def get_relationships(data):
    """Return relationship mapping."""

    rel_maps = [
        ({"labels": ["Book", "Genre"], "props": ["genre", "name"]},
         "HAS_GENRE", data["books"]),
        ({"labels": ["BookVersion", "Book"], "props": ["book_id", "_id"]},
         "VERSION_OF", data["book_versions"]),
        ({"labels": ["Book", "BookSeries"], "props": ["series_id", "_id"]},
         "ENTRY_IN", data["books"]),
        ({"labels": ["Book", "Creator"], "props": ["author_id", "_id"]},
         "AUTHORED_BY", data["books"]),
        ({"labels": ["BookVersion", "Creator"], "props": ["narrator_id", "_id"]},
         "NARRATED_BY", data["book_versions"]),
        ({"labels": ["BookVersion", "Creator"], "props": ["cover_artist_id", "_id"]},
         "COVER_ART_BY", data["book_versions"]),
        ({"labels": ["BookVersion", "Creator"], "props": ["illustrator_id", "_id"]},
         "ILLUSTRATION_BY", data["book_versions"]),
        ({"labels": ["BookVersion", "Creator"], "props": ["translator_id", "_id"]},
         "TRANSLATED_BY", data["book_versions"]),
        ({"labels": ["BookVersion", "Publisher"], "props": ["publisher_id", "_id"]},
         "PUBLISHED_BY", data["book_versions"]),
        ({"labels": ["BookVersion", "Language"], "props": ["language", "name"]},
         "HAS_LANGUAGE", data["book_versions"]),
        ({"labels": ["BookVersion", "Format"], "props": ["format", "name"]},
         "HAS_FORMAT", data["book_versions"]),
        ({"labels": ["Creator", "CreatorRole"], "props": ["roles", "name"]},
         "HAS_ROLE", data["creators"]),
        ({"labels": ["User", "Club"], "props": ["club_ids", "_id"]},
         "MEMBER_OF", data["users"]),
        ({"labels": ["User", "Country"], "props": ["country", "name"]},
         "LIVES_IN", data["users"]),
        ({"labels": ["User", "Genre"], "props": ["preferred_genres", "name"]},
         "PREFERS_GENRE", data["users"]),
        ({"labels": ["User", "Genre"], "props": ["forbidden_genres", "name"]},
         "AVOIDS_GENRE", data["users"]),
        ({"labels": ["Club", "Genre"], "props": ["preferred_genres", "name"]},
         "PREFERS_GENRE", data["clubs"]),
    ]

    return rel_maps
