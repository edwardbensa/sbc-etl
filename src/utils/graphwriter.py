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
        Upserts chained time-series relationships into Neo4j based on the provided relationship map.
        Each relationship is defined by a source label, target label, and relationship type.
        Relationship type is only between the main entity and the earliest entry in the time-series chain.
        Subsequent relationships in the chain are set to NEXT, sorted by the defined timestamp property.
        Time series chains connecting to the main entity are split based on unique discriminator combinations.
        Time-series relationships are not pruned to preserve historical data.
        """
        # Extract node labels, ids, relationship type
        source_label, source_id = list(relationship_map["source"].items())[0]
        target_label, target_id = list(relationship_map["target"].items())[0]
        rel_type = relationship_map["type"]

        # Verify time series
        if not relationship_map.get("time_series"):
            logger.error(f"Relationship '{rel_type}' is missing 'time_series' definition.")
            raise ValueError(f"Relationship '{rel_type}' is missing 'time_series' definition.")

        # Extract source _ids
        source_filename = relationship_map["filename"]
        source_docs = self.get_kg_data(source_filename)
        _ids = [i["_id"] for i in source_docs]

        if not _ids:
            return

        # Extract timestamp, disciminators, relationship properties
        timestamp_prop = relationship_map["timestamp"]
        discriminators = relationship_map.get("discriminators", [])
        relationship_properties = relationship_map.get("relationship_properties", [])

        # Assemble lists of documents to chain together based on unique discriminator combinations
        # Each list is sorted by the timestamp property to create a time-series chain
        # Get unique combinations of discriminator values across all documents
        combinations = self.get_discriminator_combinations(source_docs, discriminators)
        

        # Build queries
        # For each unique combination of discriminator values, build a query to create a time-series chain of relationships
        # Query 1: Create relationship between main entity and earliest entry in time-series chain for each unique discriminator combination
        # Query 2: Create NEXT relationships between subsequent entries in the time-series chain for each unique discriminator combination

        queries = []
        for combination in combinations:
            # Build a WHERE clause to filter documents matching the current combination of discriminator values
            where_clause = " AND ".join([f"source.{discriminators[i]} = '{combination[i]}'" for i in range(len(discriminators))])

            # Query 1: Create relationship between main entity and earliest entry in time-series chain for each unique discriminator combination
            query_1 = f"""
            MATCH (source:{source_label})
            WHERE source._id IN $ids AND {where_clause}
            WITH source
            ORDER BY source.{timestamp_prop} ASC
            WITH source, collect(source) AS sources
            WITH source, sources[0] AS earliest_source
            MATCH (target:{target_label} {{{target_id}: earliest_source.{source_id}}})
            MERGE (source)-[r:{rel_type}]->(target)
            SET r += {{ {', '.join([f'{prop}: source.{prop}' for prop in relationship_properties])} }}
            RETURN count(*) AS relationships_created
            """
            queries.append(query_1)

            # Query 2: Create NEXT relationships between subsequent entries in the time-series chain for each unique discriminator combination
            query_2 = f"""
            MATCH (source:{source_label})
            WHERE source._id IN $ids AND {where_clause}
            WITH source
            ORDER BY source.{timestamp_prop} ASC
            WITH source, collect(source) AS sources
            UNWIND range(1, length(sources) - 1) AS i
            WITH source, sources, sources[i] AS current_source, sources[i + 1] AS next_source
            MERGE (current_source)-[r:NEXT]->(next_source)
            RETURN count(*) AS relationships_created
            """
            queries.append(query_2)


        for query in queries:
            try:
                result = tx.run(query, ids=_ids)
                summary = result.consume()
                relationships_created = summary.counters.relationships_created
                logger.success(f"Upserted {relationships_created} '{rel_type}' time-series relationships.")
            except Exception as e:
                logger.error(f"Failed to upsert time-series relationships for '{rel_type}': {e}")
                raise

    def upsert_ts_relationships2(self, tx, relationship_map: dict):


        query = f"""
            UNWIND $rows AS row

            // 1. MERGE the time-series node
            MATCH (m:MainNode {id: row.mainId})
            MERGE (ts:TimeSeries {
                mainId: row.mainId,
                timestamp: row.timestamp,
                discriminators: row.discriminators
            })
            SET ts += row.payload
            MERGE (m)-[:HAS]->(ts)

            // 2. Collect all nodes for this discriminator group
            WITH m, row.discriminators AS disc
            MATCH (m)-[:HAS]->(t:TimeSeries)
            WHERE t.discriminators = disc
            WITH m, disc, t
            ORDER BY t.timestamp ASC
            WITH m, disc, collect(t) AS chain

            // 3. Rebuild NEXT chain for this discriminator group
            UNWIND range(0, size(chain)-2) AS i
            WITH chain[i] AS a, chain[i+1] AS b
            MERGE (a)-[r:NEXT]->(b)
            """
