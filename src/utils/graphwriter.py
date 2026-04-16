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

    def get_kg_data(self, entity: str):
        """Fetch the relevant data for an entity from data_path."""
        file_name = self.kg_schema[entity]["source"]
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
        source_label, source_id = list(relationship_map["source_label"].items())[0]
        target_label, target_id = list(relationship_map["target_label"].items())[0]
        rel_type = relationship_map["type"]

        # Extract source _ids
        source_docs = self.get_kg_data(source_label)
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
