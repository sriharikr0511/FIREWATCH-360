# Spark jobs, data contract, and analytical rules

## Pig-to-Spark input contract

The Spark runner prefers the latest successful Pig run manifest and reads `<output_hdfs_path>/clean_detections`. It verifies each part file is headerless and has the expected 18 CSV fields. PigStorage output has no header and the input values are simple fields without embedded delimiters. Spark reads the file with an explicit all-string schema and casts measurements using `try_cast`, so malformed optional numbers become null without dropping a valid detection. Its stable schema version is `firewatch-pig-clean-v1`:

`id, latitude, longitude, brightness, scan, track, acq_date, acq_time, acquired_at, satellite, instrument, confidence, version, bright_ti5, frp_mw, daynight, source, ingested_at`

Coordinates, acquisition date/time, ID, source and corrupt-row marker are required for a valid record. FRP and confidence are optional; their missing values are counted separately, and missing FRP does not remove a valid detection. Duplicate IDs are reduced deterministically, retaining the latest parsed `ingested_at`, matching Pig's deduplication policy. VIIRS confidence remains categorical (`h`/`high` are high confidence), never a percentage.

Timestamps are derived from NASA `acq_date` and `acq_time` as UTC. Grid origins use `floor(coordinate / resolution) * resolution`; negative values therefore map correctly (for example, `-0.25` maps to `-1` at one-degree resolution). The stable cell ID is formatted `latitude:longitude` to six decimals.

## Five DataFrame jobs

1. `fire_temporal_analysis.py`: UTC hourly counts/FRP/high-confidence counts, daily counts/FRP/active cells, day/night distribution, and source/date trends.
2. `fire_hotspot_analysis.py`: grid counts, distinct active dates, FRP, valid-FRP count, source count, and day/night counts; top 20 ordered by active days, detections, average FRP, then grid ID. This is an observed-activity ranking, not an official danger score.
3. `fire_anomaly_detection.py`: daily grid counts are zero-filled for every observed cell over the global available date span. A Spark SQL range window on day number uses the previous seven calendar days and excludes the current date. It requires seven prior dates and applies `current_count >= min_count` plus `current_count > mean + 3 * population_stddev`. A zero-variance baseline yields a null z-score; the transparent threshold can still flag a sufficiently large spike. Labels are `UNUSUAL ACTIVITY`, `NORMAL ACTIVITY`, or `INSUFFICIENT BASELINE`. These are detection-count anomalies, not ignition/spread forecasts.
4. `satellite_intelligence.py`: source totals, average/maximum FRP, high-confidence counts, day/night counts, grid activity and daily trends. Differences do not establish sensor accuracy, and detections are not asserted to be independent fires.
5. `fire_activity_classification.py`: per-cell count, active days, average and maximum FRP. It combines percentile ranks of those features into a reproducible ordering and assigns LOW/MODERATE/HIGH ACTIVITY thirds. If all observed scores tie, cells are labeled MODERATE. These are relative data-derived categories, not severity. KMeans is not included because unlabeled clusters would add little interpretable value.

The anomaly calendar treats missing dates inside the available global date span as zero observed detections, as required for the baseline. This assumes the input's date coverage is meaningful; a collection outage could otherwise look like zero activity. The run records the input path and the result is statistical, not predictive.

## Outputs and execution history

The runner writes compressed Parquet under:

```text
/firewatch/processed/spark/run_id=<RUN_ID>/temporal/
/firewatch/processed/spark/run_id=<RUN_ID>/persistent_hotspots/
/firewatch/processed/spark/run_id=<RUN_ID>/anomalies/
/firewatch/processed/spark/run_id=<RUN_ID>/satellite_intelligence/
/firewatch/processed/spark/run_id=<RUN_ID>/activity_classification/
```

Compact JSON summaries are stored under `_api/` in the same run folder and copied locally for FastAPI. The local manifest records Spark/Hadoop versions, YARN application ID where applicable, actual input-quality metrics, job/output counts, mode, duration, status, paths and errors. A run is successful only when all five jobs finish and every expected HDFS output has Parquet part files.
