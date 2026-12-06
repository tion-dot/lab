"""Read CSV members in bounded batches and stage the analysis columns in Parquet."""
import csv
import io
import re
from contextlib import contextmanager
from pathlib import Path
from zipfile import ZipFile

import pyarrow as pa
import pyarrow.csv as arrow_csv
import pyarrow.parquet as pq

from .config import ALIASES, COLUMNS, DEBUG_SIZE, KEY, MONEY, YEARS
from .download import csv_members

REQUIRED = {KEY, "contract_award_unique_key", "action_date", MONEY}
SCHEMA = pa.schema(
    [*(pa.field(column, pa.string()) for column in COLUMNS),
     pa.field("source_fy", pa.int16()), pa.field("source_order", pa.int64())]
)


def normalize_name(name):
    name = re.sub(r"[^\w]+", "_", name.strip().lower()).strip("_")
    return ALIASES.get(name, name)


def sources(inputs):
    paths = [candidate for path in inputs
             for candidate in (sorted(path.glob("*.zip")) if path.is_dir() else [path])]
    if not paths:
        raise FileNotFoundError("Не найдены исходные ZIP-архивы")
    found = {}
    for path in paths:
        match = re.fullmatch(r"FY(\d{4})_All_Contracts_Full_(\d{8})\.zip", path.name, re.IGNORECASE)
        if not path.is_file():
            raise FileNotFoundError(path)
        if not match or int(match[1]) not in YEARS:
            raise ValueError(f"{path.name}: нужен годовой ZIP All_Contracts_Full за 2022–2026")
        year = int(match[1])
        if year in found:
            raise ValueError(f"Два архива за FY {year}. Оставьте одну версию")
        found[year] = path
    return sorted(found.items())


@contextmanager
def archive_members(path):
    with ZipFile(path) as archive:
        members = csv_members(archive)
        if not members:
            raise ValueError(f"{path.name}: нет CSV")
        yield archive, sorted(members, key=lambda member: member.filename)


def inspect_header(archive, member):
    with archive.open(member) as binary, io.TextIOWrapper(binary, encoding="utf-8-sig",
                                                          newline="") as stream:
        return next(csv.reader(stream, strict=True))


def inspect_sample(path, count=100):
    with archive_members(path) as (archive, members):
        with archive.open(members[0]) as binary, io.TextIOWrapper(
            binary, encoding="utf-8-sig", newline=""
        ) as stream:
            reader = csv.reader(stream, strict=True)
            columns = next(reader)
            sample_rows = sum(1 for _ in zip(range(count), reader))
        return {"encoding": "utf-8", "format": "ZIP/CSV", "columns": columns,
                "sample_records": sample_rows, "bytes": path.stat().st_size}


def read_member(archive, member, header, invalid_row):
    mapping = {}
    for name in header:
        normalized = normalize_name(name)
        if normalized in COLUMNS and (normalized not in mapping or normalized == name):
            mapping[normalized] = name
    if missing := REQUIRED.difference(mapping):
        raise ValueError(f"{member.filename}: отсутствуют столбцы {', '.join(sorted(missing))}")
    names = list(mapping.values())
    with archive.open(member) as stream:
        reader = arrow_csv.open_csv(
            stream,
            read_options=arrow_csv.ReadOptions(block_size=8 * 1024**2, encoding="utf8"),
            parse_options=arrow_csv.ParseOptions(newlines_in_values=True,
                                                invalid_row_handler=invalid_row),
            convert_options=arrow_csv.ConvertOptions(
                include_columns=names, column_types={name: pa.string() for name in names}
            ),
        )
        for batch in reader:
            yield {
                name: batch.column(reader.schema.get_field_index(column))
                for name, column in mapping.items()
            }, batch.num_rows


def stage_archives(inputs, output, mode="full", debug_size=DEBUG_SIZE):
    """Write analytical projection, preserve source order and record loss at input."""
    paths = sources(inputs)
    output.parent.mkdir(parents=True, exist_ok=True)
    stats = []
    order = 0
    temp = output.with_suffix(".parquet.part")
    budget, remainder = divmod(debug_size, len(paths))
    try:
        with pq.ParquetWriter(temp, SCHEMA, compression="snappy") as writer:
            for index, (year, path) in enumerate(paths):
                limit = budget + (index < remainder) if mode == "debug" else None
                summary = {"year": year, "archive": path.name, "zip_bytes": path.stat().st_size,
                           "rows": 0, "malformed": 0, "members": [], "headers_normalized": 0}
                inspected = inspect_sample(path)
                summary["source_columns"] = inspected["columns"]
                summary["first_records_checked"] = inspected["sample_records"]
                with archive_members(path) as (archive, members):
                    for member in members:
                        if limit is not None and summary["rows"] >= limit:
                            break
                        header = inspect_header(archive, member)
                        summary["members"].append(member.filename)
                        summary["headers_normalized"] += sum(
                            normalize_name(name) != name for name in header
                        )

                        def invalid_row(_row, stats=summary):
                            stats["malformed"] += 1
                            return "skip"

                        for columns, count in read_member(archive, member, header, invalid_row):
                            if limit is not None:
                                count = min(count, limit - summary["rows"])
                            arrays = [
                                columns[column].slice(0, count) if column in columns else
                                pa.nulls(count, pa.string())
                                for column in COLUMNS
                            ]
                            arrays += [
                                pa.array([year] * count, pa.int16()),
                                pa.array(range(order, order + count), pa.int64()),
                            ]
                            writer.write_table(pa.Table.from_arrays(arrays, schema=SCHEMA))
                            order += count
                            summary["rows"] += count
                            if limit is not None and summary["rows"] >= limit:
                                break
                stats.append(summary)
                print(f"FY {year}: {summary['rows']:,} строк, "
                      f"{summary['malformed']:,} повреждённых", flush=True)
        if not order:
            raise ValueError("Исходные файлы не содержат записей")
        temp.replace(output)
    finally:
        temp.unlink(missing_ok=True)
    return stats


def sql_path(path):
    return "'" + Path(path).resolve().as_posix().replace("'", "''") + "'"
