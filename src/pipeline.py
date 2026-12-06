"""Run one stage or rebuild the complete, reproducible cleaning pipeline."""
import argparse
import json
import logging
import tempfile
from pathlib import Path
from zipfile import BadZipFile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from .cleaning import Cleaning
from .config import COLUMNS, DEBUG_SIZE, INTERIM, LOGS, PROCESSED, RAW
from .io_utils import sql_path, stage_archives

LOGGER = logging.getLogger(__name__)
STEPS = (
    "normalize_missing", "cast_types", "profile_missing", "normalize_categories",
    "clean_text", "validate_domain", "drop_exact_duplicates", "deduplicate_keys",
    "group_rare_categories", "flag_outliers",
)


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    part = path.with_suffix(path.suffix + ".part")
    part.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    part.replace(path)


def setup_log(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.FileHandler(path, encoding="utf-8"), logging.StreamHandler()],
        force=True,
    )


class Pipeline:
    def __init__(self, projected, output, report, sources=()):
        self.projected = projected
        self.output = output
        self.report = report
        self.sources = list(sources)

    def __enter__(self):
        self.output.parent.mkdir(parents=True, exist_ok=True)
        self.scratch = tempfile.TemporaryDirectory(prefix="duckdb-", dir=self.output.parent)
        try:
            self.cleaning = Cleaning(f"read_parquet({sql_path(self.projected)})", self.scratch.name)
        except BaseException:
            self.scratch.cleanup()
            raise
        initial = self.cleaning.rows
        malformed = sum(entry["malformed"] for entry in self.sources)
        self.cleaning.rows += malformed
        self.cleaning.record("combine_csv", after=initial, malformed=malformed,
                             files=sum(len(entry["members"]) for entry in self.sources))
        self.cleaning.record("normalize_headers",
                             columns_renamed=sum(s["headers_normalized"] for s in self.sources))
        return self

    def __exit__(self, *_exc):
        self.cleaning.db.close()
        self.scratch.cleanup()

    def step(self, name):
        return getattr(self.cleaning, name)()

    def finish(self, save=True):
        if save:
            part = self.output.with_suffix(".parquet.part")
            try:
                self.cleaning.db.execute(f"""
                    COPY (SELECT * EXCLUDE (source_order)
                          FROM {self.cleaning.name} ORDER BY source_order)
                    TO {sql_path(part)} (FORMAT PARQUET, COMPRESSION SNAPPY)
                """)
                part.replace(self.output)
            finally:
                part.unlink(missing_ok=True)
        start = self.cleaning.audit[0]["before"]
        for entry in self.cleaning.audit:
            entry["lost_pct_input"] = round(100 * entry["removed"] / start, 8)
        write_json(self.report, {
            "input_rows": start, "output_rows": self.cleaning.rows,
            "projected_columns": list(COLUMNS), "source_archives": self.sources,
            "stages": self.cleaning.audit, "missing_by_year": self.cleaning.missing_by_year,
            "outliers": self.cleaning.outliers,
        })
        return self.cleaning.rows


def run_pipeline(projected, output, report, sources=(), until=None):
    with Pipeline(projected, output, report, sources) as run:
        for step in STEPS:
            run.step(step)
            if step == until:
                return run.finish(save=False)
        return run.finish()


def run_comparison(left, right):
    left_file = pq.ParquetFile(left)
    right_file = pq.ParquetFile(right)
    if left_file.schema_arrow != right_file.schema_arrow:
        return False
    if left_file.metadata.num_rows != right_file.metadata.num_rows:
        return False
    left_batches = left_file.iter_batches(batch_size=8192)
    right_batches = right_file.iter_batches(batch_size=8192)
    return all(a.equals(b) for a, b in zip(left_batches, right_batches, strict=True))


def export_debug(projected, output, csv_output):
    output.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as db:
        source = f"read_parquet({sql_path(projected)})"
        years = [r[0] for r in db.execute(f"SELECT DISTINCT source_fy FROM {source}").fetchall()]
        quota, extra = divmod(DEBUG_SIZE, len(years))
        queries = [
            f"(SELECT * FROM {source} WHERE source_fy = {year} "
            f"ORDER BY source_order LIMIT {quota + (index < extra)})"
            for index, year in enumerate(sorted(years))
        ]
        merged = " UNION ALL ".join(queries)
        db.execute(f"COPY (SELECT * FROM ({merged}) ORDER BY source_order) "
                   f"TO {sql_path(output)} (FORMAT PARQUET, COMPRESSION SNAPPY)")
        db.execute(f"COPY (SELECT {', '.join(COLUMNS)} FROM read_parquet({sql_path(output)})) "
                   f"TO {sql_path(csv_output)} (FORMAT CSV, HEADER true)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--input", type=Path, nargs="+", help="Каталог raw или отдельные ZIP")
    source.add_argument("--projected", type=Path, help="Существующий промежуточный Parquet")
    parser.add_argument("--sources-json", type=Path, help="Журнал подготовки для --projected")
    parser.add_argument("--output", type=Path, default=PROCESSED / "clean.parquet")
    parser.add_argument("--interim", type=Path, default=INTERIM)
    parser.add_argument("--report", type=Path, default=LOGS / "cleaning.json")
    parser.add_argument("--log", type=Path, default=LOGS / "pipeline.log")
    parser.add_argument("--mode", choices=("full", "debug"), default="full")
    parser.add_argument("--stage", choices=("stage_archives", *STEPS))
    parser.add_argument("--export-debug", action="store_true")
    parser.add_argument("--verify-repeat", action="store_true")
    args = parser.parse_args()
    setup_log(args.log)
    try:
        if args.projected:
            projected = args.projected
            stats = json.loads(args.sources_json.read_text(encoding="utf-8")) if args.sources_json else []
        else:
            projected = args.interim / f"source_{args.mode}.parquet"
            stats = stage_archives(args.input or [RAW], projected, mode=args.mode)
            write_json(args.interim / f"sources_{args.mode}.json", stats)
        if args.export_debug:
            export_debug(projected, args.interim / "debug.parquet", args.interim / "debug.csv")
        if args.stage == "stage_archives":
            return
        total = run_pipeline(projected, args.output, args.report, stats, until=args.stage)
        LOGGER.info("Результат: %s строк", total)
        if args.verify_repeat and not args.stage:
            repeat = args.output.with_name(args.output.stem + "_repeat.parquet")
            repeat_audit = args.report.with_name(args.report.stem + "_repeat.json")
            run_pipeline(projected, repeat, repeat_audit, stats)
            if not run_comparison(args.output, repeat):
                raise ValueError("Повторный запуск дал другой результат")
            repeat.unlink()
            repeat_audit.unlink()
            record = json.loads(args.report.read_text(encoding="utf-8"))
            write_json(args.report, {**record, "repeat_matches": True})
    except (OSError, ValueError, BadZipFile, pa.ArrowInvalid, duckdb.Error) as error:
        LOGGER.error("%s", error)
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
