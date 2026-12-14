from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

# Decoded bytes per batch when a load file has to be read row by row.
BATCH_TARGET_BYTES = 64 * 1024 * 1024
# The footer gives encoded sizes, which understate decoded width for
# dictionary- or RLE-encoded data, so the first row group is read at no more
# than this many rows: no more than a page of the source holds anyway, since
# pyarrow's writer (and dlt's) checks its page size every 1024 rows.
FIRST_BATCH_MAX_ROWS = 1024
MAX_BATCH_ROWS = 65536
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


def _rows_for(per_row_bytes: int, target_bytes: int) -> int:
    return max(1, min(MAX_BATCH_ROWS, target_bytes // max(1, per_row_bytes)))


def iter_bounded_batches(
    source: pq.ParquetFile, target_bytes: int = BATCH_TARGET_BYTES
) -> Iterator[pa.RecordBatch]:
    """Yield ``source``'s rows in batches of about ``target_bytes`` decoded.

    The first row group's batch size comes from the footer, capped at
    ``FIRST_BATCH_MAX_ROWS``; each later row group's from the decoded width of
    the batches already read. A reader also holds one page per column of the
    source, so memory is about one batch plus a page per column, whatever the
    file's size.
    """
    meta = source.metadata
    if meta.num_rows == 0:
        return
    encoded = sum(meta.row_group(i).total_byte_size for i in range(meta.num_row_groups))
    rows = min(FIRST_BATCH_MAX_ROWS, _rows_for(encoded // meta.num_rows, target_bytes))
    seen_rows = seen_bytes = 0
    for group in range(meta.num_row_groups):
        for batch in source.iter_batches(batch_size=rows, row_groups=[group]):
            seen_rows += batch.num_rows
            seen_bytes += batch.nbytes
            yield batch
        if seen_rows:
            rows = _rows_for(seen_bytes // seen_rows, target_bytes)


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
