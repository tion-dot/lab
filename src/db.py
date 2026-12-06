"""Load SQLite and PostgreSQL from the same Parquet, then compare them."""
import argparse
import csv
import io
import os
import sqlite3
import time
from datetime import timedelta
from pathlib import Path
from statistics import median
from uuid import uuid4

import duckdb
import psycopg2
from dotenv import load_dotenv
from psycopg2 import sql
from psycopg2.extras import execute_values

from .config import CHUNK_SIZE, KEY, LOGS, PROCESSED, ROOT
from .io_utils import sql_path
from .pipeline import write_json

DIMENSIONS = {
    "agency": ("awarding_agency_code", "awarding_agency_name"),
    "award_type": ("award_type_code", "award_type"),
    "recipient": ("recipient_uei", "recipient_name"),
    "contract": ("contract_award_unique_key", "award_id_piid"),
}
INDEX = "CREATE INDEX idx_transaction_action_date ON contract_transaction (action_date)"
COUNT = "SELECT count(*) FROM contract_transaction"
GROUP = """
SELECT agency_code, count(*) AS transactions, sum(obligation_cents)
FROM contract_transaction
GROUP BY agency_code
ORDER BY transactions DESC, agency_code ASC NULLS LAST
LIMIT 10
"""
FACT = f"""{KEY}, contract_award_unique_key, modification_number, action_date,
    last_modified_date, awarding_agency_code, recipient_uei, award_type_code,
    primary_place_of_performance_state_code, (federal_action_obligation * 100)::BIGINT,
    number_of_offers_received, transaction_description"""


def select_tables(source):
    for table, (key, label) in DIMENSIONS.items():
        partitions = 16 if table == "contract" else 1
        for partition in range(partitions):
            shard = f"AND hash({key}) % {partitions} = {partition}" if partitions > 1 else ""
            yield table, f"""
                SELECT {key}, arg_max({label}, struct_pack(
                    modified := coalesce(last_modified_date, TIMESTAMP '-infinity'),
                    acted := action_date, key := {KEY}
                ))
                FROM {source} WHERE {key} IS NOT NULL {shard} GROUP BY {key}
            """
    yield "contract_transaction", f"SELECT {FACT} FROM {source}"


def serialize_row(row):
    return tuple(value.isoformat() if hasattr(value, "isoformat") else value for value in row)


def sqlite_insert(cursor, table, rows):
    placeholders = ", ".join(["?"] * len(rows[0]))
    cursor.executemany(f"INSERT INTO {table} VALUES ({placeholders})", map(serialize_row, rows))


def pg_insert(cursor, table, rows):
    execute_values(cursor, f"INSERT INTO {table} VALUES %s", rows, page_size=1_000)


def pg_copy(cursor, table, rows):
    # Quote all actual fields, including empty strings. The unquoted empty field denotes NULL.
    contents = io.StringIO(newline="")
    writer = csv.writer(contents, quoting=csv.QUOTE_NOTNULL, lineterminator="\n")
    writer.writerows(map(serialize_row, rows))
    contents.seek(0)
    cursor.copy_expert(f"COPY {table} FROM STDIN WITH (FORMAT CSV, NULL '')", contents)


def load(cursor, data, source, write):
    started = time.perf_counter()
    previous = None
    for table, query in select_tables(source):
        if table != previous:
            print(f"{write.__name__}: {table}", flush=True)
            previous = table
        data.execute(query)
        while rows := data.fetchmany(CHUNK_SIZE):
            write(cursor, table, rows)
    return started


def measure(cursor, query, parameters=()):
    timings = []
    output = None
    for _ in range(3):
        start = time.perf_counter()
        cursor.execute(query, parameters)
        output = cursor.fetchall()
        timings.append(time.perf_counter() - start)
    return median(timings), [{str(i): item for i, item in enumerate(row)} for row in output]


def query_summary(cursor, placeholder, start, end):
    range_query = ("SELECT count(*), sum(obligation_cents) FROM contract_transaction "
                   f"WHERE action_date >= {placeholder} AND action_date < {placeholder}")
    explain = "EXPLAIN QUERY PLAN" if placeholder == "?" else "EXPLAIN"
    params = (start.isoformat(), end.isoformat())
    count_seconds, count = measure(cursor, COUNT)
    group_seconds, group = measure(cursor, GROUP)
    before_seconds, before = measure(cursor, range_query, params)
    cursor.execute(INDEX)
    cursor.execute("ANALYZE contract_transaction")
    after_seconds, after = measure(cursor, range_query, params)
    cursor.execute(f"{explain} {range_query}", params)
    plan = cursor.fetchall()
    if before != after:
        raise ValueError("Разные результаты запроса с индексом и без него")
    return {"count_seconds": count_seconds, "count": count[0]["0"],
            "group_seconds": group_seconds, "group": group,
            "range_before_seconds": before_seconds, "range_after_seconds": after_seconds,
            "range": before, "plan": plan}


def sqlite_load(path, data, source, start, end):
    path.parent.mkdir(parents=True, exist_ok=True)
    part = path.with_suffix(".part.sqlite3")
    if part.exists():
        part.unlink()
    try:
        connection = sqlite3.connect(part)
        try:
            connection.execute("PRAGMA foreign_keys = ON")
            connection.executescript((ROOT / "sql/schema_sqlite.sql").read_text(encoding="utf-8"))
            with connection:
                started = load(connection.cursor(), data, source, sqlite_insert)
            elapsed = time.perf_counter() - started
            metrics = query_summary(connection.cursor(), "?", start, end)
            if connection.execute("PRAGMA foreign_key_check").fetchone():
                raise ValueError("SQLite: найдена нарушенная внешняя ссылка")
            connection.commit()
        finally:
            connection.close()
        part.replace(path)
    finally:
        part.unlink(missing_ok=True)
    return {"load_seconds": elapsed, "bytes": path.stat().st_size,
            "version": sqlite3.sqlite_version, **metrics}


def pg_load(connection, data, source, start, end, keep_schema):
    schema_sql = (ROOT / "sql/schema_postgres.sql").read_text(encoding="utf-8")
    metrics = {}
    for method, writer in (("batch", pg_insert), ("copy", pg_copy)):
        schema = f"lab1_{method}_{uuid4().hex[:8]}"
        with connection, connection.cursor() as cursor:
            cursor.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            cursor.execute(sql.SQL("SET LOCAL search_path TO {}").format(sql.Identifier(schema)))
            cursor.execute(schema_sql)
            began = load(cursor, data, source, writer)
        elapsed = time.perf_counter() - began
        with connection, connection.cursor() as cursor:
            cursor.execute(sql.SQL("SET LOCAL search_path TO {}").format(sql.Identifier(schema)))
            result = query_summary(cursor, "%s", start, end)
            cursor.execute("""
                SELECT sum(pg_total_relation_size(oid)) FROM pg_class
                WHERE relnamespace = %s::regnamespace AND relkind = 'r'
            """, (schema,))
            size = int(cursor.fetchone()[0])
            cursor.execute("SHOW server_version")
            version = cursor.fetchone()[0]
            kept = keep_schema and method == "copy"
            if not kept:
                cursor.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
        metrics[method] = {"load_seconds": elapsed, "bytes": size, "version": version,
                           "schema": schema if kept else None, **result}
    return metrics


def run(parquet, sqlite_path, report, sqlite_only=False, keep_schema=False):
    load_dotenv(ROOT / ".env")
    with duckdb.connect() as data:
        data.execute("SET memory_limit = '4GB'")
        data.execute("SET threads = 2")
        data.execute("SET preserve_insertion_order = false")
        source = f"read_parquet({sql_path(parquet)})"
        start = data.execute(f"SELECT min(action_date) FROM {source} "
                             "WHERE action_date >= DATE '2024-06-01'").fetchone()[0]
        if start is None:
            start = data.execute(f"SELECT min(action_date) FROM {source}").fetchone()[0]
        if start is None:
            raise ValueError("В очищенном наборе нет транзакций")
        end = start + timedelta(days=7)
        sqlite_metrics = sqlite_load(sqlite_path, data, source, start, end)
        results = {"range_start": start, "range_end": end, "sqlite": sqlite_metrics}
        if not sqlite_only:
            missing = [key for key in ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD")
                       if not os.getenv(key)]
            if missing:
                raise ValueError("Укажите в .env: " + ", ".join(missing))
            postgres = psycopg2.connect(connect_timeout=10)
            try:
                results["postgres"] = pg_load(postgres, data, source, start, end, keep_schema)
            finally:
                postgres.close()
            for method in results["postgres"].values():
                for key in ("count", "group", "range"):
                    if method[key] != sqlite_metrics[key]:
                        raise ValueError(f"Контрольный результат {key} отличается в СУБД")
        write_json(report, results)
        return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=PROCESSED / "clean.parquet")
    parser.add_argument("--sqlite", type=Path, default=PROCESSED / "contracts.sqlite")
    parser.add_argument("--report", type=Path, default=LOGS / "databases.json")
    parser.add_argument("--sqlite-only", action="store_true")
    parser.add_argument("--keep-postgres-schema", action="store_true")
    args = parser.parse_args()
    run(args.input, args.sqlite, args.report, args.sqlite_only, args.keep_postgres_schema)


if __name__ == "__main__":
    main()
