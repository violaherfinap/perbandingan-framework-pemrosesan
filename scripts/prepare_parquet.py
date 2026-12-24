from __future__ import annotations

import sys
import urllib.request
from pathlib import Path

if str(Path(__file__).resolve().parents[1]) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow as pa
import pyarrow.parquet as pq

from common.config import DATA_PROCESSED, DATA_RAW, DATASET_URL, RAW_FILE

COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "tip_amount",
    "tolls_amount",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
]

SCHEMA = pa.schema(
    [
        pa.field("tpep_pickup_datetime", pa.timestamp("us")),
        pa.field("tpep_dropoff_datetime", pa.timestamp("us")),
        pa.field("passenger_count", pa.int64()),
        pa.field("trip_distance", pa.float64()),
        pa.field("PULocationID", pa.int32()),
        pa.field("DOLocationID", pa.int32()),
        pa.field("payment_type", pa.int64()),
        pa.field("fare_amount", pa.float64()),
        pa.field("extra", pa.float64()),
        pa.field("tip_amount", pa.float64()),
        pa.field("tolls_amount", pa.float64()),
        pa.field("total_amount", pa.float64()),
        pa.field("congestion_surcharge", pa.float64()),
        pa.field("Airport_fee", pa.float64()),
    ]
)


def main() -> None:
    DATA_RAW.mkdir(parents=True, exist_ok=True)
    DATA_PROCESSED.mkdir(parents=True, exist_ok=True)

    if not RAW_FILE.exists():
        print(f"Mengunduh dataset mentah dari {DATASET_URL} ...")
        urllib.request.urlretrieve(DATASET_URL, RAW_FILE)
        print(f"Dataset mentah tersimpan: {RAW_FILE} ({RAW_FILE.stat().st_size:,} byte)")

    table = pq.read_table(RAW_FILE, columns=COLUMNS).select(COLUMNS).cast(SCHEMA)
    output = DATA_PROCESSED / "trips.parquet"
    pq.write_table(
        table,
        output,
        compression="zstd",
        compression_level=3,
        use_dictionary=True,
    )
    print(f"Baris: {table.num_rows:,}; kolom: {table.num_columns}")
    print(f"Parquet kanonik tersimpan: {output} ({output.stat().st_size:,} byte)")


if __name__ == "__main__":
    main()
