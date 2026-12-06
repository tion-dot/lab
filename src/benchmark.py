"""Compare formats, dtypes and dataframe engines on an identical input slice."""
import argparse
import gc
import io
import platform
import statistics
import sys
import threading
import time
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd
import polars as pl
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

from .config import AGENCY, COLUMNS, FIELDS, INTERIM, LOGS, MONEY
from .pipeline import write_json

REPEATS = 3
PROCESS = psutil.Process()
THRESHOLD = 10_000


def measure(action):
    times, peaks, growth = [], [], []
    for _ in range(REPEATS):
        gc.collect()
        baseline = PROCESS.memory_info().rss
        samples = [baseline]
        stop = threading.Event()

        def sample(stop=stop, samples=samples):
            while not stop.wait(0.001):
                samples.append(PROCESS.memory_info().rss)

        monitor = threading.Thread(target=sample, daemon=True)
        monitor.start()
        started = time.perf_counter()
        try:
            result = action()
            times.append(time.perf_counter() - started)
            samples.append(PROCESS.memory_info().rss)
            del result
        finally:
            stop.set()
            monitor.join()
        peaks.append(max(samples))
        growth.append(max(samples) - baseline)
    return {
        "seconds": statistics.median(times),
        "peak_rss_bytes": round(statistics.median(peaks)),
        "additional_rss_bytes": round(statistics.median(growth)),
    }


def type_frame(raw):
    typed = raw.copy()
    for column, (dtype, _) in FIELDS.items():
        if dtype == "date":
            typed[column] = pd.to_datetime(raw[column], errors="coerce").dt.normalize()
        elif dtype == "datetime":
            typed[column] = pd.to_datetime(
                raw[column], errors="coerce", format="mixed", utc=True
            ).dt.tz_localize(None)
        elif dtype in {"Int16", "Int32"}:
            numeric = pd.to_numeric(raw[column], errors="coerce")
            lo, hi = (-32768, 32767) if dtype == "Int16" else (-2147483648, 2147483647)
            typed[column] = numeric.where(numeric.between(lo, hi) & numeric.mod(1).eq(0)).astype(dtype)
        elif dtype.startswith("decimal"):
            # Numeric kernels use float64 for identical pandas and Polars comparisons.
            typed[column] = pd.to_numeric(raw[column], errors="coerce").astype("float64")
        else:
            typed[column] = raw[column].astype(dtype if dtype == "category" else "string[pyarrow]")
    return typed


def overview(path):
    frame = pd.read_parquet(path, columns=list(COLUMNS)).astype(object)
    return {
        "rows": len(frame),
        "columns": len(frame.columns),
        "profile": [
            {"column": column, "dtype": str(frame[column].dtype),
             "unique": int(frame[column].nunique()),
             "unique_fraction": float(frame[column].nunique() / len(frame)),
             "missing_fraction": float(frame[column].isna().mean()),
             "memory_bytes": int(frame[column].memory_usage(index=False, deep=True))}
            for column in frame
        ],
    }


def formats(raw, folder):
    configurations = {
        "CSV": ("csv", lambda p: raw.to_csv(p, index=False),
                lambda p: pd.read_csv(p, dtype=object, keep_default_na=False, na_values=[""])),
        "Pickle": ("pkl", lambda p: raw.to_pickle(p), pd.read_pickle),
        "Feather": ("feather", lambda p: raw.to_feather(p), pd.read_feather),
        "Parquet (Snappy)": ("parquet", lambda p: raw.to_parquet(p, compression="snappy", index=False),
                             pd.read_parquet),
    }
    rows = []
    for label, (ext, write, read) in configurations.items():
        path = folder / f"raw.{ext}"
        write_result = measure(lambda write=write, path=path: write(path))
        read_result = measure(lambda read=read, path=path: read(path))
        rows.append({"format": label, "bytes": path.stat().st_size,
                     "write_seconds": write_result["seconds"],
                     "read_seconds": read_result["seconds"]})
    path = folder / "raw.parquet"
    partial = measure(lambda: pd.read_parquet(path, columns=["action_date", AGENCY, MONEY]))
    rows.append({"format": "Parquet, 3 столбца", "bytes": None, "write_seconds": None,
                 "read_seconds": partial["seconds"]})
    for row in rows:
        row["size_vs_csv"] = row["bytes"] / rows[0]["bytes"] if row["bytes"] is not None else None
    return rows


def optimize(raw, typed, folder):
    paths = [folder / "raw.parquet", folder / "typed.parquet"]
    typed.to_parquet(paths[1], compression="snappy", index=False)
    results = []
    info = {}
    memory_by_column = {}
    for label, frame, path in zip(("before", "after"), (raw, typed), paths, strict=True):
        profile = io.StringIO()
        frame.info(buf=profile, memory_usage="deep", show_counts=True)
        info[label] = profile.getvalue()
        memory_by_column[label] = frame.memory_usage(index=False, deep=True).to_dict()
        timing = {
            "file_bytes": path.stat().st_size,
            "memory_bytes": int(frame.memory_usage(index=True, deep=True).sum()),
            "read_seconds": measure(lambda path=path: pd.read_parquet(path))["seconds"],
            "group_seconds": measure(lambda frame=frame: frame.groupby(
                AGENCY, observed=True, dropna=True
            ).size())["seconds"],
            "categories": sum(isinstance(dtype, pd.CategoricalDtype) for dtype in frame.dtypes),
        }
        results.append(timing)
    return {"before": results[0], "after": results[1],
            "info": info, "memory_by_column": memory_by_column}


def compare_engines(typed, folder):
    path = folder / "engines.parquet"
    usable = typed.loc[:, [AGENCY, MONEY]]
    usable[AGENCY] = usable[AGENCY].astype("string[pyarrow]")
    usable.dropna(subset=[AGENCY, MONEY]).to_parquet(path, index=False, compression="snappy")
    pandas = pd.read_parquet(path)
    polars = pl.read_parquet(path)
    keys = sorted(pandas[AGENCY].unique())
    reference = {AGENCY: keys, "position": list(range(len(keys)))}
    pandas_ref, polars_ref = pd.DataFrame(reference), pl.DataFrame(reference)

    def pd_filter():
        return pandas[pandas[MONEY].abs().ge(THRESHOLD)]

    def pl_filter():
        return polars.filter(pl.col(MONEY).abs() >= THRESHOLD)

    def pd_group():
        return pandas.groupby(AGENCY, observed=True, sort=False, as_index=False)[MONEY].median()

    def pl_group(lazy=False):
        frame = polars.lazy() if lazy else polars
        return frame.group_by(AGENCY).agg(pl.col(MONEY).median())

    def pd_sort():
        return pandas.sort_values([AGENCY, MONEY])

    def pl_sort():
        return polars.sort([AGENCY, MONEY])

    def pd_join():
        return pandas.merge(pandas_ref, on=AGENCY, how="inner", validate="m:1")

    def pl_join():
        return polars.join(polars_ref, on=AGENCY, how="inner", validate="m:1")

    def pd_chain():
        return pd.read_parquet(path).loc[
            lambda frame: frame[MONEY].abs().ge(THRESHOLD)
        ].groupby(AGENCY, observed=True, as_index=False)[MONEY].median().sort_values(AGENCY)

    def pl_chain():
        return pl.scan_parquet(path).filter(pl.col(MONEY).abs() >= THRESHOLD).group_by(
            AGENCY
        ).agg(pl.col(MONEY).median()).sort(AGENCY).collect()

    def pairs(frame):
        if isinstance(frame, pd.DataFrame):
            return sorted(frame[[AGENCY, MONEY]].itertuples(index=False, name=None))
        return sorted(frame.select(AGENCY, MONEY).iter_rows())

    if not (pairs(pd_group()) == pairs(pl_group()) == pairs(pl_group(lazy=True).collect())
            and pairs(pd_chain()) == pairs(pl_chain())
            and pairs(pd_filter()) == pairs(pl_filter())
            and pairs(pd_sort()) == pairs(pl_sort())
            and pairs(pd_join()) == pairs(pl_join())):
        raise ValueError("Разные результаты pandas и Polars")

    tasks = (
        ("Чтение Parquet", lambda: pd.read_parquet(path), lambda: pl.read_parquet(path)),
        ("Фильтрация", pd_filter, pl_filter),
        ("Группировка и медиана", pd_group, pl_group),
        ("Группировка в lazy", None, lambda: pl_group(lazy=True).collect()),
        ("Сортировка", pd_sort, pl_sort),
        ("Соединение со справочником", pd_join, pl_join),
        ("Цепочка чтения и операций", pd_chain, pl_chain),
    )
    rows = []
    for label, pandas_op, polars_op in tasks:
        p = measure(pandas_op) if pandas_op else None
        q = measure(polars_op)
        rows.append({"operation": label, "pandas": p, "polars": q,
                     "speedup": p["seconds"] / q["seconds"] if p else None})
    return rows, len(pandas)


def save_chart(labels, series, y_label, path):
    fig, axis = plt.subplots(figsize=(8, 4))
    positions = range(len(labels))
    width = 0.75 / len(series)
    for i, (name, values) in enumerate(series.items()):
        offset = (i - (len(series) - 1) / 2) * width
        axis.bar([x + offset for x in positions],
                 [float("nan") if x is None else x for x in values], width, label=name)
    axis.set_xticks(list(positions), labels, rotation=20, ha="right")
    axis.set_ylabel(y_label)
    axis.legend()
    axis.grid(axis="y", alpha=0.25)
    fig.tight_layout()
    fig.savefig(path, dpi=160)
    plt.close(fig)


def run(input_path, folder, report_path):
    folder.mkdir(parents=True, exist_ok=True)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    raw = pd.read_parquet(input_path, columns=list(COLUMNS)).astype(object)
    if raw.empty:
        raise ValueError("Пустой вход для экспериментов")
    typed = type_frame(raw)
    serialize = formats(raw, folder)
    types = optimize(raw, typed, folder)
    engines, measured = compare_engines(typed, folder)
    write_json(report_path, {
        "scope_rows": len(raw), "engines_rows": measured, "repeats": REPEATS,
        "system": {"platform": platform.platform(), "cpu": platform.processor(),
                   "threads": psutil.cpu_count(), "memory": psutil.virtual_memory().total,
                   "python": sys.version, "pandas": pd.__version__, "polars": pl.__version__,
                   "pyarrow": pa.__version__, "parquet_source_rows": pq.ParquetFile(
                       input_path).metadata.num_rows},
        "overview": overview(input_path), "formats": serialize,
        "optimization": types, "engines": engines,
    })
    export = report_path.parent
    save_chart([item["format"] for item in serialize], {
        "Чтение": [item["read_seconds"] for item in serialize],
        "Запись": [item["write_seconds"] for item in serialize],
    }, "Время, с", export / "formats.png")
    save_chart(["Память", "Размер файла"], {
        "До": [types["before"][key] / 10**6 for key in ("memory_bytes", "file_bytes")],
        "После": [types["after"][key] / 10**6 for key in ("memory_bytes", "file_bytes")],
    }, "Объём, МБ", export / "types.png")
    save_chart([item["operation"] for item in engines], {
        name: [item[name]["seconds"] * 1000 if item[name] else None for item in engines]
        for name in ("pandas", "polars")
    }, "Время, мс", export / "engines.png")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=INTERIM / "debug.parquet")
    parser.add_argument("--work", type=Path, default=INTERIM / "measurements")
    parser.add_argument("--report", type=Path, default=LOGS / "measurements.json")
    args = parser.parse_args()
    run(args.input, args.work, args.report)


if __name__ == "__main__":
    main()
