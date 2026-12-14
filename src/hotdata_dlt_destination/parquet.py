from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

# Decoded bytes per batch when a load file has to be read row by row.
BATCH_TARGET_BYTES = 64 * 1024 * 1024
# The most rows a batch holds. pyarrow's writer (and dlt's) checks its page
# size every 1024 rows, so a reader already holds up to that many rows of each
# column at once; capping the batch there adds no new floor, and bounds a row
# group whose decoded width the footer understates (dictionary or RLE data).
MAX_BATCH_ROWS = 1024
# Rows per page check for files this destination writes, so a page of wide rows
# stays near the 1 MiB page size instead of growing to 1024 rows.
WRITE_BATCH_ROWS = 64
_READ_BUFFER_BYTES = 8 * 1024 * 1024


def write_table_parquet(table: pa.Table, path: str | Path) -> None:
    pq.write_table(table, Path(path))


def open_parquet(path: str | Path) -> pq.ParquetFile:
    """Open a parquet file for streaming reads; only the footer is read here."""
    return pq.ParquetFile(Path(path), buffer_size=_READ_BUFFER_BYTES, pre_buffer=False)


def read_whole_file(path: str | Path) -> pa.Table:
    """Decode a whole parquet file into memory. Only the client-side combines need it."""
    return pq.read_table(Path(path))


def _rows_for(per_row_bytes: float, target_bytes: int) -> int:
    return max(1, min(MAX_BATCH_ROWS, int(target_bytes // max(1.0, per_row_bytes))))


def iter_bounded_batches(
    source: pq.ParquetFile, target_bytes: int = BATCH_TARGET_BYTES
) -> Iterator[pa.RecordBatch]:
    """Yield ``source``'s rows in batches of about ``target_bytes`` decoded.

    Each row group is sized from its own footer width, scaled by the most any
    row group read so far has decoded to per footer byte, and never above
    ``MAX_BATCH_ROWS``: a narrow row group does not size a wide one after it.
    A reader also holds one page per column of the source, up to 1024 rows, so
    memory is a few batches plus a page per column, whatever the file's size.
    """
    meta = source.metadata
    ratio = 1.0  # decoded bytes per footer byte, the most seen so far
    for group in range(meta.num_row_groups):
        info = meta.row_group(group)
        if info.num_rows == 0:
            continue
        footer_width = max(1, info.total_byte_size) / info.num_rows
        rows = _rows_for(footer_width * ratio, target_bytes)
        decoded = 0
        for batch in source.iter_batches(batch_size=rows, row_groups=[group]):
            decoded += batch.nbytes
            yield batch
        ratio = max(ratio, decoded / max(1, info.total_byte_size))


class BatchedWriter:
    """A parquet writer that groups small batches into row groups of about
    ``target_bytes``, so reading in small batches does not write tiny row groups."""

    def __init__(self, path: str, schema: pa.Schema, target_bytes: int = BATCH_TARGET_BYTES):
        self._writer = pq.ParquetWriter(path, schema, write_batch_size=WRITE_BATCH_ROWS)
        self._pending: list[pa.RecordBatch] = []
        self._pending_bytes = 0
        self._target = target_bytes
        self.rows = 0

    def write(self, batch: pa.RecordBatch) -> None:
        if not batch.num_rows:
            return
        self._pending.append(batch)
        self._pending_bytes += batch.nbytes
        self.rows += batch.num_rows
        if self._pending_bytes >= self._target:
            self._flush()

    def _flush(self) -> None:
        if self._pending:
            self._writer.write_table(pa.Table.from_batches(self._pending))
            self._pending, self._pending_bytes = [], 0

    def __enter__(self) -> BatchedWriter:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        try:
            if exc_type is None:
                self._flush()
        finally:
            self._writer.close()
