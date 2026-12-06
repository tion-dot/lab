"""Stage each full archive in an isolated temporary directory on a hosted runner."""
import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .config import DEBUG_SIZE, INTERIM, YEARS
from .download import archive_url, download
from .io_utils import SCHEMA, stage_archives
from .pipeline import export_debug, write_json


def prepare(interim, debug_only=False):
    interim.mkdir(parents=True, exist_ok=True)
    mode = "debug" if debug_only else "full"
    projected = interim / f"source_{mode}.parquet"
    partial = projected.with_suffix(".parquet.part")
    records = []
    offset = 0
    try:
        with pq.ParquetWriter(partial, SCHEMA, compression="snappy") as writer:
            for year in YEARS:
                with TemporaryDirectory(prefix=f"FY{year}-", dir=interim) as directory:
                    folder = Path(directory)
                    url = archive_url(year)
                    path = folder / url.rsplit("/", 1)[-1]
                    print(f"Загрузка FY {year}", flush=True)
                    info = download(url, path)
                    staged_year = folder / "source.parquet"
                    entry, = stage_archives([path], staged_year, mode=mode,
                                             debug_size=DEBUG_SIZE // len(YEARS))
                    for batch in pq.ParquetFile(staged_year).iter_batches(batch_size=50_000):
                        index = batch.schema.get_field_index("source_order")
                        values = [batch.column(i) for i in range(batch.num_columns)]
                        values[index] = pc.add(values[index], offset)
                        writer.write_batch(pa.RecordBatch.from_arrays(values, schema=SCHEMA))
                    offset += entry["rows"]
                    records.append({**entry, **info, "url": url})
        partial.replace(projected)
    finally:
        partial.unlink(missing_ok=True)
    write_json(interim / f"sources_{mode}.json", records)
    export_debug(projected, interim / "debug.parquet", interim / "debug.csv")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interim", type=Path, default=INTERIM)
    parser.add_argument("--debug-only", action="store_true", help="Прочитать только срез")
    args = parser.parse_args()
    prepare(args.interim, args.debug_only)


if __name__ == "__main__":
    main()
