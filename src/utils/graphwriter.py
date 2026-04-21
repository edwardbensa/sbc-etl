"""Class for upserting nodes and relationships to Neo4j using knowledge graph schema."""

# Imports
import json
from pathlib import Path
from loguru import logger


class GraphWriter:
    """Tools for creating a knowledge graph in Neo4j using knowledge graph schema JSON."""
    def __init__(self, driver, kg_schema: dict, data_path: Path):
        self.driver = driver
        self.kg_schema = kg_schema
        self.data_path = data_path
        self.entities = self.get_entities()

    def get_entities(self):
        """Extracts the dictionary of entities from the knowledge graph schema."""
        entities = {i["filename"]: i for i in self.kg_schema["entities"]}
        return entities

    def get_kg_data(self, entity: str):
        """Fetch the relevant data for an entity from data_path."""
        file_name = self.kg_schema[entity]["filename"]
        file_path = self.data_path / f"{file_name}.json"
        if not file_path.exists():
            logger.warning(f"No data file found for entity '{entity}' at {file_path}.")
            return []

        try:
            with open(file_path, "r", encoding="utf-8") as f:
                data = json.load(f)
                logger.info(f"Loaded {len(data)} records for entity '{entity}'.")
                return data
        except Exception as e:
            logger.error(f"Failed to load data for entity '{entity}': {e}")
            raise

    def get_discriminator_combinations(self, documents: list, discriminators: list):
        """Creates a mapping of unique discriminator value combinations to lists of documents."""
        combinations = set()
        for doc in documents:
            # Create a tuple of discriminator values for the current document
            combination = tuple(doc.get(discriminator) for discriminator in discriminators)
            combinations.add(combination)
        return list(combinations)

    def upsert_nodes(self, tx, entity: str):
        """
        Upserts nodes into Neo4j Aura based on the provided label and node data.
        Uses MERGE to ensure no duplicates based on the _id property.
        """
        label = self.kg_schema[entity]["label"]
        nodes = self.get_kg_data(entity)

        if not nodes:
            logger.info(f"No nodes to upsert for label '{label}'.")
            return

        query = f"""
        UNWIND $nodes AS node
        MERGE (n:{label} {{_id: node._id}})
        SET n += node
        """

        try:
            result = tx.run(query, nodes=nodes)
            summary = result.consume()
            total_upserted = summary.counters.nodes_created + summary.counters.nodes_updated
            logger.success(f"Upserted {total_upserted} '{label}' nodes.")
        except Exception as e:
            logger.error(f"Failed to upsert nodes for label '{label}': {e}")
            raise

    def upsert_simple_relationships(self, tx, relationship_map: dict):
        """
        Upserts simple relationships into Neo4j based on the provided relationship map.
        Prunes old relationships for the updated batch.
        Each relationship is defined by a source label, target label, and relationship type.
        """
        # Extract node labels, ids, relationship type
        source_label, source_id = list(relationship_map["source"].items())[0]
        target_label, target_id = list(relationship_map["target"].items())[0]
        rel_type = relationship_map["type"]

        # Extract source _ids
        source_filename = relationship_map["filename"]
        source_docs = self.get_kg_data(source_filename)
        _ids = [i["_id"] for i in source_docs]

        if not _ids:
            return

        # Delete old relationships and create new ones
        query = f"""
        MATCH (source:{source_label})
        WHERE source._id IN $ids
        OPTIONAL MATCH (source)-[old_rel:{rel_type}]->()
        DELETE old_rel
        WITH source
        WHERE source.{source_id} IS NOT NULL
        UNWIND source.{source_id} AS value
        MATCH (target:{target_label} {{{target_id}: value}})
        MERGE (source)-[:{rel_type}]->(target)
        RETURN count(*) AS relationships_created
        """

        try:
            result = tx.run(query, ids=_ids)
            summary = result.consume()
            relationships_created = summary.counters.relationships_created
            logger.success(f"Upserted {relationships_created} '{rel_type}' relationships.")
        except Exception as e:
            logger.error(f"Failed to upsert relationships for '{rel_type}': {e}")
            raise

    def upsert_ts_relationships(self, tx, relationship_map: dict):
        """
        Efficient, atomic upsert of time-series relationships.

        - Groups target nodes by discriminator combinations
        - Sorts each group by timestamp
        - Rebuilds the NEXT chain atomically
        - Connects source to oldest target using the specified relationship type
        - Supports relationship properties
        """

        # Extract node labels, ids, relationship type
        source_label, source_id = list(relationship_map["source"].items())[0]
        target_label, target_id = list(relationship_map["target"].items())[0]
        rel_type = relationship_map["type"]

        if not relationship_map.get("is_time_series"):
            raise ValueError(f"Relationship '{rel_type}' must have is_time_series: true")

        timestamp_prop = relationship_map["timestamp"]
        discriminators = relationship_map.get("discriminators", [])
        rel_props = relationship_map.get("properties", [])

        # Load source documents
        source_filename = relationship_map["filename"]
        source_docs = self.get_kg_data(source_filename)
        _ids = [i["_id"] for i in source_docs]

        if not _ids:
            return

        # Load all target documents
        target_docs = self.get_kg_data(target_label)

        # Group by discriminator combinations
        def combo_key(doc):
            return tuple(doc.get(d) for d in discriminators)

        groups = {}
        for doc in target_docs:
            groups.setdefault(combo_key(doc), []).append(doc)

        # Build atomic Cypher for each source + discriminator group
        for source_doc in source_docs:
            source_value = source_doc.get(source_id)

            for combo, docs in groups.items():

                # Filter docs belonging to this source
                docs_for_source = [d for d in docs if d.get(target_id) == source_value]
                if not docs_for_source:
                    continue

                # Build discriminator map for Cypher
                discriminator_map = {
                    d: v for d, v in zip(discriminators, combo)
                }

                # Build relationship properties map
                rel_props_map = {
                    p: source_doc.get(p) for p in rel_props
                }

                # Atomic Cypher
                query = f"""
                // Match the source node
                MATCH (s:{source_label} {{_id: $source_id}})

                // Match all target nodes for this source + discriminator group
                MATCH (t:{target_label})
                WHERE t.{target_id} = $source_value
                AND ALL(k IN keys($disc) WHERE t[k] = $disc[k])

                // Sort by timestamp
                WITH s, t
                ORDER BY t.{timestamp_prop}

                // Collect sorted nodes
                WITH s, collect(t) AS ts

                // Delete old NEXT edges for this chain
                FOREACH (n IN ts |
                    FOREACH (old IN [(n)-[r:NEXT]->() | r] |
                        DELETE old
                    )
                )

                // Rebuild NEXT chain atomically
                FOREACH (i IN range(0, size(ts)-2) |
                    MERGE (ts[i])-[:NEXT]->(ts[i+1])
                )

                // Connect source → oldest
                WITH s, ts
                MERGE (s)-[r:{rel_type}]->(ts[0])
                SET r += $rel_props
                """

                try:
                    result = tx.run(
                        query,
                        source_id=source_doc["_id"],
                        source_value=source_value,
                        disc=discriminator_map,
                        rel_props=rel_props_map,
                    )
                    summary = result.consume()
                    logger.success(f"Upserted atomic time-series relationships for '{rel_type}'.")
                except Exception as e:
                    logger.error(f"Failed to upsert time-series relationships for '{rel_type}': {e}")
                    raise
