from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_RAW = ROOT / "data" / "raw"
DATA_PROCESSED = ROOT / "data" / "processed"
RAW_FILE = DATA_RAW / "yellow_tripdata_2024-01.parquet"
DATASET_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"

TASK2_FORMAT = "Parquet"
TASK2_RESULTS = ROOT / "results"
FORMAT_FILES = {TASK2_FORMAT: DATA_PROCESSED / "trips.parquet"}
DATASET_ROW_COUNT = 2964624
DATASET_COLUMN_COUNT = 14

SEED = 42
WARMUP_RUNS = 1
MEASURED_RUNS = 5
FRAMEWORK_THREADS = 4
