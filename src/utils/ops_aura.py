"""MongoDB -> AuraDB polyglot persistence utility functions"""

# Imports
from collections import defaultdict
from loguru import logger


def sync_deletions(driver, db, since, label_map: dict):
    """
    Fetch deletions from MongoDB and remove corresponding nodes in AuraDB.
    """
    # Fetch deletions since last sync
    query = {"deleted_at": {"$gt": since}}
    deletions = list(db["deletions"].find(query))

    if not deletions:
        logger.info("No new deletions to sync.")
        return

    # Group IDs by their Neo4j label using the provided map
    label_groups = defaultdict(list)
    for doc in deletions:
        collection_name = doc.get("original_collection")
        original_id = doc.get("original_id")

        if not collection_name or not original_id:
            logger.warning(f"Skipping malformed deletion record: {doc}.")
            continue

        label = label_map.get(collection_name)
        if not label:
            logger.warning(f"No Neo4j label mapped for collection '{collection_name}'.")
            continue

        label_groups[label].append(str(doc["_id"]))

    # Execute batch deletions in AuraDB
    try:
        with driver.session() as session:
            for label, ids in label_groups.items():
                query = f"MATCH (n:{label}) WHERE n._id IN $ids DETACH DELETE n"

                logger.debug(f"Deleting {len(ids)} nodes with label '{label}'")

                result = session.run(query, ids=ids)
                summary = result.consume()

                logger.success(
                    f"Deleted {summary.counters.nodes_deleted} '{label}' nodes "
                    f"({summary.counters.relationships_deleted} relationships)"
                )
    except Exception as e:
        logger.error(f"Failed to sync deletions: {e}")
        raise


def deduplicate_nodes(driver, label, identifier="_id"):
    """
    Removes duplicate nodes in Neo4j Aura based on the specified identifier property.
    Keeps one node per identifier and deletes all others (including relationships).

    Parameters:
        driver: Neo4j driver instance
        label (str): Node label to check for duplicates (e.g., "Person")

    Returns:
        int: Number of duplicate nodes deleted
    """

    delete_query = f"""
    MATCH (n:{label})
    WHERE n.{identifier} IS NOT NULL
    WITH n.{identifier} AS id, collect(n) AS nodes
    WHERE size(nodes) > 1
    CALL (nodes) {{
        WITH nodes
        WITH nodes[0] AS keep, nodes[1..] AS duplicates
        UNWIND duplicates AS d
        DETACH DELETE d
        RETURN count(d) AS deleted_count
    }}
    RETURN sum(deleted_count) AS total_deleted
    """

    with driver.session() as session:
        result = session.run(delete_query)
        deleted_count = result.single()["total_deleted"] or 0

    logger.info(f"Number of duplicate nodes deleted for {label} label: {deleted_count}")

    return deleted_count


def upsert_nodes(tx, label, rows, id_field="_id"):
    """Generic AuraDB upsert function"""
    query = f"""
    UNWIND $rows AS row
    MERGE (n:{label} {{_id: row.{id_field}}})
    SET n += row
    """
    tx.run(query, rows=rows)
    logger.success(f"Upserted {len(rows)} '{label}' nodes into Neo4j database.")


def clear_all_nodes(driver):
    """Clear all nodes in graph."""
    query = "MATCH (n) DETACH DELETE n"
    with driver.session() as session:
        session.run(query)
    logger.info("All nodes and relationships cleared.")


def cleanup_nodes(driver, label_props: dict, batch_size: int = 5000):
    """
    Remove specified properties from nodes of given labels, safely and in batches.
    """
    max_iterations: int = 1000

    for label, props in label_props.items():
        logger.info(f"Cleaning up {label} nodes")

        total_nodes_touched = 0
        removal_counts = {prop: 0 for prop in props}

        for prop in props:
            iterations = 0
            while iterations < max_iterations:
                iterations += 1

                query = f"""
                MATCH (n:{label})
                WHERE n.{prop} IS NOT NULL
                WITH n LIMIT $batch_size
                REMOVE n.{prop}
                RETURN count(n) AS removed
                """

                with driver.session() as session:
                    result = session.run(query, batch_size=batch_size)
                    removed = result.single()["removed"]

                if removed == 0:
                    break

                removal_counts[prop] += removed
                total_nodes_touched += removed

        # Build readable summary
        removal_summary = ", ".join(
            f"{prop}={count}" for prop, count in removal_counts.items()
        )

        logger.success(
            f"Cleaned up {label}. n_nodes={total_nodes_touched}. Removals: {removal_summary}"
        )


def ensure_constraints(driver, constraints_map):
    """
    Ensure unique constraints exist for all primary identifiers.
    """
    with driver.session() as session:
        for label, prop in constraints_map.items():
            query = (
                f"CREATE CONSTRAINT {label.lower()}_{prop}_unique "
                f"IF NOT EXISTS FOR (n:{label}) REQUIRE n.{prop} IS UNIQUE"
                )
            session.run(query)
            logger.info(f"Verified constraint for {label}({prop})")


def create_relationships(tx, rel_map, rel: str, source_docs):
    """
    Create relationship between two labels
    while pruning old relationships for the updated batch.
    """
    # Extract node labels, fields, updated source _ids
    source_label = rel_map["labels"][0]
    target_label = rel_map["labels"][1]
    source_prop = rel_map["props"][0]
    target_prop = rel_map["props"][1]
    updated_ids = [i["_id"] for i in source_docs]

    if not updated_ids:
        return

    # Delete only the specific relationship type for nodes being updated
    query = f"""
    MATCH (source:{source_label})
    WHERE source._id IN $ids
    OPTIONAL MATCH (source)-[old_rel:{rel}]->()
    DELETE old_rel
    WITH source
    WHERE source.{source_prop} IS NOT NULL
    UNWIND source.{source_prop} AS value
    MATCH (target:{target_label} {{{target_prop}: value}})
    MERGE (source)-[:{rel}]->(target)
    RETURN count(*) AS relationships_created
    """

    result = tx.run(query, ids=updated_ids)
    count = result.single()["relationships_created"]
    logger.info(f"Created {count} relationships of type {rel}")
