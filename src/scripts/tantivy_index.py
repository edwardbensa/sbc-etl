import os
import tantivy
import polars as pl
from src.config import DATA_DIR

# Load the data from the Parquet file
df = pl.read_parquet(DATA_DIR / "ISNI_persons.parquet")
isni_list = df.select("isni").to_series().to_list()
names_list = df.select("names").to_series().to_list()

# Build the Tantivy schema
schema_builder = tantivy.SchemaBuilder()
schema_builder.add_text_field("name", stored=True)
schema_builder.add_text_field("isni", stored=True)
schema = schema_builder.build()

# Create the Tantivy index
index_path = DATA_DIR / "isni_index"
os.makedirs(index_path, exist_ok=True)
index = tantivy.Index(schema, path=index_path.as_posix())

writer = index.writer()
with writer:
    for isni, name in zip(isni_list, names_list):
        # Unwrap the lists
        n_names = [n for n in name]
        for n in n_names:
            writer.add_document(tantivy.Document(name=n, isni=isni))

# Reload the index to make the changes available for search
index.reload()

# Create a searcher
searcher = index.searcher()
