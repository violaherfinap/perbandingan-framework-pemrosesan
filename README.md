# Perbandingan Framework Pemrosesan Data: Pandas, Dask, dan Polars

Tugas Benchmarking 2 mata kuliah **Desain Aplikasi Big Data**. Repositori ini berisi kode, hasil pengukuran, dan grafik perbandingan tiga framework pemrosesan data pada satu format yang sama, yaitu Parquet. Laporan akhir tidak disertakan di repositori ini.

Disusun oleh **Viola Herfina Putri (L0224026)**, Program Studi Sains Data, Fakultas Teknologi Informasi dan Sains Data, Universitas Sebelas Maret, 2026.

## Dataset

- **Sumber:** NYC Taxi & Limousine Commission (TLC) Trip Record Data, yellow taxi Januari 2024.
- **URL:** <https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet>
- **Data kanonik:** 2.964.624 baris, 14 kolom dari 19 kolom sumber.
- **Format uji:** satu berkas Parquet (`data/processed/trips.parquet`, sekitar 45,62 MB) dengan kompresi Zstandard level 3.
- **Kolom:** `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `passenger_count`, `trip_distance`, `PULocationID`, `DOLocationID`, `payment_type`, `fare_amount`, `extra`, `tip_amount`, `tolls_amount`, `total_amount`, `congestion_surcharge`, `Airport_fee`.
- Seluruh baris dipertahankan tanpa imputasi; nilai kosong pada `passenger_count`, `congestion_surcharge`, dan `Airport_fee` masing-masing 140.162 baris.

Data mentah dan Parquet hasil olahan tidak di-commit karena ukurannya besar. `scripts/prepare_parquet.py` mengunduh dataset lalu membentuk Parquet kanonik secara otomatis.

## Isi repositori

```text
.
├── common/
│   ├── __init__.py       # pengaturan opsional TZDIR
│   ├── config.py         # path, dataset, seed, konfigurasi benchmark
│   └── queries.py        # lima query benchmark
├── scripts/
│   ├── prepare_parquet.py    # unduh data dan bentuk Parquet kanonik
│   ├── benchmark_framework.py # benchmark 5 query x 3 framework
│   └── make_charts.py        # membuat ulang grafik Tugas 2
├── results/
│   ├── query_runs.csv
│   ├── query_summary.csv
│   ├── verification.json
│   ├── environment.json
│   ├── dataset_info.json
│   └── fig_*.png
├── requirements.txt
└── README.md
```

## Instalasi

Prasyarat: Python 3.12 dan koneksi internet.

```powershell
uv venv --python 3.12 .venv
uv pip install --python .venv\Scripts\python.exe -r requirements.txt
```

Alternatif tanpa `uv`:

```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
```

## Menjalankan ulang

Jalankan dari root repositori:

```powershell
.venv\Scripts\python.exe scripts\prepare_parquet.py
.venv\Scripts\python.exe scripts\benchmark_framework.py
.venv\Scripts\python.exe scripts\make_charts.py
```

- `prepare_parquet.py` mengunduh berkas mentah bila belum ada, memilih 14 kolom kanonik, lalu menulis `data/processed/trips.parquet`.
- `benchmark_framework.py` membaca Parquet tersebut dan menjalankan lima query pada Pandas, Dask, dan Polars. Waktu yang diukur adalah end-to-end: baca file + eksekusi query + materialisasi hasil. Hasil ditulis ke `results/`.
- `make_charts.py` membuat ulang dua grafik dari `results/query_summary.csv`.

## Metode singkat

- **Format data:** Parquet untuk semua framework.
- **Pandas:** eager in-memory, single-threaded.
- **Dask:** `read_parquet` lokal dengan `blocksize="16MB"` (tiga partisi sesuai row group), scheduler `threads`, empat worker.
- **Polars:** `scan_parquet` lazy lalu `collect`, dibatasi `POLARS_MAX_THREADS=4`.
- **Query:** (Q1) full scan agregasi, (Q2) filter + agregasi per `payment_type`, (Q3) projeksi tiga kolom + agregasi, (Q4) time series harian Januari 2024, (Q5) top-N 10 zona pickup.
- **Protokol:** satu kali pemanasan, lima pengukuran per pasangan query-framework, urutan diacak dengan seed 42, metrik median/min/maks/stdev, dan verifikasi hasil terhadap baseline DuckDB (toleransi relatif 1e-9, absolut 1e-5).
- **Lingkungan uji:** Windows 11, Intel Core Ultra 5 125H (14 core / 18 logical), RAM 7,4 GB, Python 3.12.5, Pandas 3.1.2, Dask 2026.11.0, Polars 2.2.0, PyArrow 26.0.1, NumPy 2.5.5.

## Ringkasan hasil

Median waktu end-to-end per query (detik):

| Query | Pandas | Dask | Polars | Tercepat |
|---|---:|---:|---:|---|
| Q1 full scan | 0,1238 | 0,1170 | 0,0158 | Polars |
| Q2 filter + agregasi | 0,4308 | 0,2879 | 0,0922 | Polars |
| Q3 projeksi | 0,1595 | 0,1663 | 0,0303 | Polars |
| Q4 time series | 1,5389 | 0,2569 | 0,2734 | Dask (selisih tipis) |
| Q5 top-N | 0,6333 | 0,1761 | 0,0192 | Polars |

Polars tercepat pada empat dari lima query (hingga 33,03x lebih cepat dari Pandas). Dask unggul pada Q4 dan lebih cepat dari Pandas pada Q2, Q4, dan Q5, tetapi belum lebih cepat pada Q3. Detail setiap pengulangan tersedia di `results/query_runs.csv` dan `results/query_summary.csv`.

## Catatan

- Pengukuran mencakup pembacaan berkas Parquet dari page cache hangat setelah pemanasan; hasil bukan benchmark I/O disk dingin.
- Seluruh pasangan query-framework terverifikasi identik terhadap baseline DuckDB (`results/verification.json`).
- Data mentah dan Parquet hasil olahan tidak disertakan dalam repositori; jalankan `scripts/prepare_parquet.py` untuk membuatnya kembali.
