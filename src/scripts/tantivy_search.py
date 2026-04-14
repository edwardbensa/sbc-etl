"""Search Tantivy index for ISNI persons and return results as Polars DataFrame."""

# Imports
import os
import tantivy
import polars as pl
from src.config import DATA_DIR

# Build Tantivy schema and load index
schema_builder = tantivy.SchemaBuilder()
schema_builder.add_text_field("name", stored=True)
schema_builder.add_text_field("isni", stored=True)
schema = schema_builder.build()

index_path = DATA_DIR / "isni_index"
index = tantivy.Index(schema, path=index_path.as_posix())

# Create a searcher
index.reload()  # Ensure the index is up-to-date
searcher = index.searcher()

# Run a search query
query = index.parse_query("0000000382626033", ["name", "isni"])
(best_score, best_doc_address) = searcher.search(query, 3).hits[0]
best_doc = searcher.doc(best_doc_address)
print(best_doc)
