"""Scrub a local copy of the externally produced state_comments Parquet file."""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.transforms.public_contacts import clean_state_comment


def build_state_comments(source: Path, destination: Path) -> Path:
    """Mask free text while retaining original identifiers, locators, schema and row order."""
    if source.resolve() == destination.resolve():
        raise ValueError("Keep the state comments source separate from the scrubbed copy")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with pq.ParquetFile(source) as data, TemporaryDirectory(dir=destination.parent) as work:
        schema = data.schema_arrow
        text_fields = [
            field for field in schema
            if field.name not in {"jurisdiction", "comment_id", "url"}
            and (pa.types.is_string(field.type) or pa.types.is_large_string(field.type))
        ]
        if "comment" not in {field.name for field in text_fields}:
            raise ValueError("Expected state_comments.comment text")
        staged = Path(work) / "state_comments.parquet"
        with BufferedParquetWriter(staged, schema, compression="zstd") as writer:
            for batch in data.iter_batches(batch_size=4096):
                for field in text_fields:
                    index = schema.get_field_index(field.name)
                    values = [clean_state_comment(v) if v else v for v in batch.column(index).to_pylist()]
                    batch = batch.set_column(index, field, pa.array(values, type=field.type))
                writer.write_batch(batch)
        staged.replace(destination)
    return destination


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    build_state_comments(args.source, args.destination)
