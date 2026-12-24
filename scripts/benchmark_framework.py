from __future__ import annotations

import gc
import json
import math
import numbers
import os
import random
import statistics
import sys
import time
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

os.environ.setdefault("POLARS_MAX_THREADS", "4")

import dask
import dask.dataframe as dd
import duckdb
import pandas as pd
import polars as pl

from common.config import (
    FORMAT_FILES,
    FRAMEWORK_THREADS,
    MEASURED_RUNS,
    SEED,
    TASK2_FORMAT,
    TASK2_RESULTS,
    WARMUP_RUNS,
)
from common.queries import QUERIES, QUERY_DESCRIPTIONS, QUERY_ORDER

FRAMEWORKS = ["Pandas", "Dask", "Polars"]
DATA_PATH = FORMAT_FILES[TASK2_FORMAT]
DASK_BLOCKSIZE = "16MB"


def normalize_cell(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, numbers.Integral):
        return int(value)
    if isinstance(value, numbers.Real):
        return float(value)
    return value


def cells_equal(a, b) -> bool:
    a = normalize_cell(a)
    b = normalize_cell(b)
    if isinstance(a, int) and isinstance(b, int):
        return a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-5)
    return a == b


def rows_equal(rows_a, rows_b) -> bool:
    if len(rows_a) != len(rows_b):
        return False
    for row_a, row_b in zip(rows_a, rows_b):
        if len(row_a) != len(row_b):
            return False
        if not all(cells_equal(a, b) for a, b in zip(row_a, row_b)):
            return False
    return True


def run_pandas(qid: str, path: Path):
    df = pd.read_parquet(path, engine="pyarrow")
    if qid == "Q1_full_scan":
        return pd.DataFrame(
            [
                {
                    "n_rows": len(df),
                    "sum_total_amount": df["total_amount"].sum(),
                    "sum_trip_distance": df["trip_distance"].sum(),
                    "sum_tip_amount": df["tip_amount"].sum(),
                }
            ]
        )
    if qid == "Q2_filter_aggregation":
        mask = (
            df["payment_type"].notna()
            & df["passenger_count"].notna()
            & (df["trip_distance"] > 1)
            & (df["trip_distance"] <= 10)
            & (df["total_amount"] > 0)
        )
        out = (
            df.loc[mask]
            .groupby("payment_type", as_index=False)
            .agg(
                n_rows=("fare_amount", "size"),
                avg_fare=("fare_amount", "mean"),
                avg_distance=("trip_distance", "mean"),
            )
            .sort_values("payment_type")
            .reset_index(drop=True)
        )
        return out
    if qid == "Q3_projection":
        return pd.DataFrame(
            [
                {
                    "n_rows": len(df),
                    "distinct_locations": df["PULocationID"].nunique(),
                    "min_pickup": df["tpep_pickup_datetime"].min(),
                    "sum_total_amount": df["total_amount"].sum(),
                }
            ]
        )
    if qid == "Q4_time_series":
        t = df["tpep_pickup_datetime"]
        mask = (t >= pd.Timestamp("2024-01-01")) & (t < pd.Timestamp("2024-02-01"))
        f = df.loc[mask]
        out = (
            f.assign(pickup_date=f["tpep_pickup_datetime"].dt.date)
            .groupby("pickup_date", as_index=False)
            .agg(
                n_rows=("total_amount", "size"),
                sum_total_amount=("total_amount", "sum"),
            )
            .sort_values("pickup_date")
            .reset_index(drop=True)
        )
        return out
    if qid == "Q5_top_n":
        f = df.loc[df["PULocationID"].notna()]
        out = (
            f.groupby("PULocationID", as_index=False)
            .agg(n_rows=("trip_distance", "size"), avg_distance=("trip_distance", "mean"))
            .sort_values(["n_rows", "PULocationID"], ascending=[False, True])
            .head(10)
            .reset_index(drop=True)
        )
        return out
    raise ValueError(qid)


def run_dask(qid: str, path: Path):
    df = dd.read_parquet(path, blocksize=DASK_BLOCKSIZE)
    if qid == "Q1_full_scan":
        n_rows, sum_total, sum_dist, sum_tip = dask.compute(
            len(df),
            df["total_amount"].sum(),
            df["trip_distance"].sum(),
            df["tip_amount"].sum(),
        )
        return pd.DataFrame(
            [
                {
                    "n_rows": n_rows,
                    "sum_total_amount": sum_total,
                    "sum_trip_distance": sum_dist,
                    "sum_tip_amount": sum_tip,
                }
            ]
        )
    if qid == "Q2_filter_aggregation":
        mask = (
            df["payment_type"].notnull()
            & df["passenger_count"].notnull()
            & (df["trip_distance"] > 1)
            & (df["trip_distance"] <= 10)
            & (df["total_amount"] > 0)
        )
        out = (
            df[mask]
            .groupby("payment_type")
            .agg(
                n_rows=("fare_amount", "size"),
                avg_fare=("fare_amount", "mean"),
                avg_distance=("trip_distance", "mean"),
            )
            .compute()
            .reset_index()
            .sort_values("payment_type")
            .reset_index(drop=True)
        )
        return out
    if qid == "Q3_projection":
        n_rows, distinct_locations, min_pickup, sum_total = dask.compute(
            len(df),
            df["PULocationID"].nunique(),
            df["tpep_pickup_datetime"].min(),
            df["total_amount"].sum(),
        )
        return pd.DataFrame(
            [
                {
                    "n_rows": n_rows,
                    "distinct_locations": distinct_locations,
                    "min_pickup": min_pickup,
                    "sum_total_amount": sum_total,
                }
            ]
        )
    if qid == "Q4_time_series":
        t = df["tpep_pickup_datetime"]
        mask = (t >= pd.Timestamp("2024-01-01")) & (t < pd.Timestamp("2024-02-01"))
        f = df[mask]
        f = f.assign(pickup_date=f["tpep_pickup_datetime"].dt.floor("D"))
        out = (
            f.groupby("pickup_date")
            .agg(
                n_rows=("total_amount", "size"),
                sum_total_amount=("total_amount", "sum"),
            )
            .compute()
            .reset_index()
            .sort_values("pickup_date")
            .reset_index(drop=True)
        )
        out["pickup_date"] = pd.to_datetime(out["pickup_date"]).dt.date
        return out
    if qid == "Q5_top_n":
        f = df[df["PULocationID"].notnull()]
        out = (
            f.groupby("PULocationID")
            .agg(n_rows=("trip_distance", "size"), avg_distance=("trip_distance", "mean"))
            .reset_index()
            .sort_values(["n_rows", "PULocationID"], ascending=[False, True])
            .compute()
            .head(10)
            .reset_index(drop=True)
        )
        return out
    raise ValueError(qid)


def run_polars(qid: str, path: Path):
    lf = pl.scan_parquet(path)
    if qid == "Q1_full_scan":
        return lf.select(
            pl.len().alias("n_rows"),
            pl.col("total_amount").sum().alias("sum_total_amount"),
            pl.col("trip_distance").sum().alias("sum_trip_distance"),
            pl.col("tip_amount").sum().alias("sum_tip_amount"),
        ).collect()
    if qid == "Q2_filter_aggregation":
        return (
            lf.filter(
                pl.col("payment_type").is_not_null()
                & pl.col("passenger_count").is_not_null()
                & (pl.col("trip_distance") > 1)
                & (pl.col("trip_distance") <= 10)
                & (pl.col("total_amount") > 0)
            )
            .group_by("payment_type")
            .agg(
                pl.len().alias("n_rows"),
                pl.col("fare_amount").mean().alias("avg_fare"),
                pl.col("trip_distance").mean().alias("avg_distance"),
            )
            .sort("payment_type")
            .collect()
        )
    if qid == "Q3_projection":
        return lf.select(
            pl.len().alias("n_rows"),
            pl.col("PULocationID").n_unique().alias("distinct_locations"),
            pl.col("tpep_pickup_datetime").min().alias("min_pickup"),
            pl.col("total_amount").sum().alias("sum_total_amount"),
        ).collect()
    if qid == "Q4_time_series":
        return (
            lf.filter(
                (pl.col("tpep_pickup_datetime") >= pl.datetime(2024, 1, 1))
                & (pl.col("tpep_pickup_datetime") < pl.datetime(2024, 2, 1))
            )
            .with_columns(pl.col("tpep_pickup_datetime").dt.date().alias("pickup_date"))
            .group_by("pickup_date")
            .agg(
                pl.len().alias("n_rows"),
                pl.col("total_amount").sum().alias("sum_total_amount"),
            )
            .sort("pickup_date")
            .collect()
        )
    if qid == "Q5_top_n":
        return (
            lf.filter(pl.col("PULocationID").is_not_null())
            .group_by("PULocationID")
            .agg(
                pl.len().alias("n_rows"),
                pl.col("trip_distance").mean().alias("avg_distance"),
            )
            .sort(["n_rows", "PULocationID"], descending=[True, False])
            .head(10)
            .collect()
        )
    raise ValueError(qid)


RUNNERS = {"Pandas": run_pandas, "Dask": run_dask, "Polars": run_polars}


def result_to_rows(result, framework: str):
    if framework == "Polars":
        return result.rows()
    return list(result.itertuples(index=False, name=None))


def run_once(qid: str, framework: str):
    start = time.perf_counter()
    result = RUNNERS[framework](qid, DATA_PATH)
    elapsed = time.perf_counter() - start
    return elapsed, result


def duckdb_baseline():
    con = duckdb.connect()
    baselines = {}
    rows_by_query = {}
    for qid in QUERY_ORDER:
        sql = QUERIES[qid].format(source=f"read_parquet('{str(DATA_PATH).replace(chr(39), chr(39) * 2)}')")
        rows_by_query[qid] = con.execute(sql).fetchall()
    con.close()
    return rows_by_query


def main() -> None:
    assert DATA_PATH.exists(), DATA_PATH
    TASK2_RESULTS.mkdir(parents=True, exist_ok=True)
    print(f"Dataset: {DATA_PATH} ({DATA_PATH.stat().st_size:,} bytes)")

    print("Menghitung baseline DuckDB untuk verifikasi...")
    baseline = duckdb_baseline()

    with dask.config.set(scheduler="threads", num_workers=FRAMEWORK_THREADS):
        print("Verifikasi hasil setiap framework...")
        verification = {
            "all_ok": True,
            "mismatches": [],
            "rows_returned": {qid: {} for qid in QUERY_ORDER},
            "tolerance": {"rel_tol": 1e-9, "abs_tol": 1e-5},
        }
        for qid in QUERY_ORDER:
            for framework in FRAMEWORKS:
                _, result = run_once(qid, framework)
                rows = result_to_rows(result, framework)
                verification["rows_returned"][qid][framework] = len(rows)
                if not rows_equal(baseline[qid], rows):
                    verification["all_ok"] = False
                    verification["mismatches"].append(
                        {"query": qid, "framework": framework}
                    )
                    print(f"  MISMATCH {qid} {framework}")
                del result
                gc.collect()
        assert verification["all_ok"], verification["mismatches"]
        print("  Semua hasil framework identik dengan baseline DuckDB.")

        pairs = [(qid, fw) for qid in QUERY_ORDER for fw in FRAMEWORKS]
        random.Random(SEED).shuffle(pairs)
        runs = []
        for order_index, (qid, framework) in enumerate(pairs, start=1):
            for _ in range(WARMUP_RUNS):
                _, result = run_once(qid, framework)
                del result
                gc.collect()
            for repeat in range(1, MEASURED_RUNS + 1):
                elapsed, result = run_once(qid, framework)
                runs.append(
                    {
                        "query": qid,
                        "framework": framework,
                        "repeat": repeat,
                        "order": order_index,
                        "elapsed_s": elapsed,
                    }
                )
                del result
                gc.collect()
            median_pair = statistics.median(
                [
                    r["elapsed_s"]
                    for r in runs
                    if r["query"] == qid and r["framework"] == framework
                ]
            )
            print(
                f"[{order_index:02d}/{len(pairs)}] {qid:24s} {framework:7s} "
                f"median={median_pair:.6f} s"
            )

    runs_df = pd.DataFrame(runs)
    runs_df.to_csv(TASK2_RESULTS / "query_runs.csv", index=False)

    summary_rows = []
    for qid in QUERY_ORDER:
        pandas_median = runs_df[
            (runs_df["query"] == qid) & (runs_df["framework"] == "Pandas")
        ]["elapsed_s"].median()
        for framework in FRAMEWORKS:
            values = runs_df[
                (runs_df["query"] == qid) & (runs_df["framework"] == framework)
            ]["elapsed_s"]
            median = statistics.median(values)
            summary_rows.append(
                {
                    "query": qid,
                    "framework": framework,
                    "median_s": median,
                    "min_s": float(values.min()),
                    "max_s": float(values.max()),
                    "stdev_s": float(values.std(ddof=1)) if len(values) > 1 else 0.0,
                    "mean_s": float(values.mean()),
                    "runs": len(values),
                    "speedup_vs_pandas": pandas_median / median,
                }
            )
    summary = pd.DataFrame(summary_rows)
    summary["rank"] = summary.groupby("query")["median_s"].rank(method="min").astype(int)
    summary.to_csv(TASK2_RESULTS / "query_summary.csv", index=False)

    verification["query_descriptions"] = QUERY_DESCRIPTIONS
    verification["protocol"] = {
        "warmup_runs": WARMUP_RUNS,
        "measured_runs": MEASURED_RUNS,
        "seed": SEED,
        "order": "pasangan query-framework diacak dengan seed tetap",
        "timing_scope": "end-to-end: baca file + eksekusi query + materialisasi hasil",
        "task2_format": TASK2_FORMAT,
        "framework_threads": FRAMEWORK_THREADS,
        "dask_scheduler": "threads",
        "dask_blocksize": DASK_BLOCKSIZE,
        "polars_lazy": True,
    }
    (TASK2_RESULTS / "verification.json").write_text(
        json.dumps(verification, indent=2), encoding="utf-8"
    )

    environment = {
        "python": sys.version.split()[0],
        "pandas": pd.__version__,
        "dask": dask.__version__,
        "polars": pl.__version__,
        "pyarrow": __import__("pyarrow").__version__,
        "numpy": __import__("numpy").__version__,
        "dataset_format": TASK2_FORMAT,
        "dataset_path": str(DATA_PATH.relative_to(Path(__file__).resolve().parents[1])).replace(
            "\\", "/"
        ),
        "dataset_size_bytes": DATA_PATH.stat().st_size,
        "framework_threads": FRAMEWORK_THREADS,
        "polars_max_threads_env": os.environ.get("POLARS_MAX_THREADS"),
        "dask_scheduler": "threads",
        "dask_blocksize": DASK_BLOCKSIZE,
        "task2_plan_verbosity": "n/a",
    }
    (TASK2_RESULTS / "environment.json").write_text(
        json.dumps(environment, indent=2), encoding="utf-8"
    )

    print("\nRingkasan (median detik):")
    pivot = summary.pivot(index="query", columns="framework", values="median_s").loc[
        QUERY_ORDER, FRAMEWORKS
    ]
    print(pivot.to_string(float_format=lambda x: f"{x:.6f}"))
    print("\nSpeedup vs Pandas:")
    pivot_speed = summary.pivot(
        index="query", columns="framework", values="speedup_vs_pandas"
    ).loc[QUERY_ORDER, FRAMEWORKS]
    print(pivot_speed.to_string(float_format=lambda x: f"{x:.2f}"))


if __name__ == "__main__":
    main()
