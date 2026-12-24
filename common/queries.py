QUERY_ORDER = [
    "Q1_full_scan",
    "Q2_filter_aggregation",
    "Q3_projection",
    "Q4_time_series",
    "Q5_top_n",
]

QUERIES = {
    "Q1_full_scan": """
        SELECT COUNT(*) AS n_rows,
               SUM(total_amount) AS sum_total_amount,
               SUM(trip_distance) AS sum_trip_distance,
               SUM(tip_amount) AS sum_tip_amount
        FROM {source}
    """,
    "Q2_filter_aggregation": """
        SELECT payment_type,
               COUNT(*) AS n_rows,
               AVG(fare_amount) AS avg_fare,
               AVG(trip_distance) AS avg_distance
        FROM {source}
        WHERE payment_type IS NOT NULL
          AND passenger_count IS NOT NULL
          AND trip_distance > 1
          AND trip_distance <= 10
          AND total_amount > 0
        GROUP BY payment_type
        ORDER BY payment_type
    """,
    "Q3_projection": """
        SELECT COUNT(*) AS n_rows,
               COUNT(DISTINCT PULocationID) AS distinct_locations,
               MIN(tpep_pickup_datetime) AS min_pickup,
               SUM(total_amount) AS sum_total_amount
        FROM {source}
    """,
    "Q4_time_series": """
        SELECT CAST(tpep_pickup_datetime AS DATE) AS pickup_date,
               COUNT(*) AS n_rows,
               SUM(total_amount) AS sum_total_amount
        FROM {source}
        WHERE tpep_pickup_datetime >= TIMESTAMP '2024-01-01 00:00:00'
          AND tpep_pickup_datetime < TIMESTAMP '2024-02-01 00:00:00'
        GROUP BY pickup_date
        ORDER BY pickup_date
    """,
    "Q5_top_n": """
        SELECT PULocationID,
               COUNT(*) AS n_rows,
               AVG(trip_distance) AS avg_distance
        FROM {source}
        WHERE PULocationID IS NOT NULL
        GROUP BY PULocationID
        ORDER BY n_rows DESC, PULocationID ASC
        LIMIT 10
    """,
}

QUERY_DESCRIPTIONS = {
    "Q1_full_scan": "Agregasi seluruh baris (COUNT dan SUM) pada beberapa kolom numerik.",
    "Q2_filter_aggregation": "Filter trip_distance, total_amount, dan passenger_count lalu agregasi per payment_type.",
    "Q3_projection": "Hanya membaca tiga kolom (pickup_datetime, PULocationID, total_amount) tanpa filter.",
    "Q4_time_series": "Agregasi harian pada Januari 2024 berdasarkan tanggal pickup.",
    "Q5_top_n": "Sepuluh zona pickup dengan jumlah perjalanan terbanyak beserta rata-rata jarak.",
}
