# Pig queries and output schemas

All source relations use the normalized 18-column FIREWATCH landing CSV schema, loaded as `chararray` first so bad optional numbers can be treated as null without discarding an otherwise valid detection. Output is comma-delimited `PigStorage` with **no header row**. Every output directory also has a JSON manifest schema; local API readers use it to assign column names. Use `PigStorage(',')` in Pig/Spark for these known primitive source rows: inspected landing values do not contain embedded delimiters or quoted multiline fields. The raw NASA snapshot has a different 14-column layout and is intentionally not mixed into the normalized landing input.

## Source schema

`id, latitude, longitude, brightness, scan, track, acq_date, acq_time, acquired_at, satellite, instrument, confidence, version, bright_ti5, frp, daynight, source, ingested_at`

The cleaning operation filters repeated headers, malformed records, invalid coordinates and missing acquisition/source fields. It groups by stable detection `id`, retaining the row with latest `ingested_at`; repeated IDs are reported in `duplicates`. Invalid FRP is separately reported, while its detection remains in clean output with nullable `frp_mw`.

## Output schemas

| Output | Columns |
|---|---|
| `clean_detections` | `id, latitude, longitude, brightness, scan, track, acq_date, acq_time, acquired_at, satellite, instrument, confidence, version, bright_ti5, frp_mw, daynight, source, ingested_at` |
| `invalid_records` | `id, latitude, longitude, brightness, scan, track, acq_date, acq_time, acquired_at, satellite, instrument, confidence, version, bright_ti5, frp_raw, parsed_frp, daynight, source, ingested_at` |
| `invalid_frp` | `id, latitude, longitude, acq_date, acq_time, satellite, source, confidence, frp_raw` |
| `duplicates` | `id, duplicate_rows` |
| `repeated_headers` | Same 18-column source schema as the normalized landing CSV |
| `high_confidence/observations` | Same 18-column schema as `clean_detections` |
| `high_confidence/by_satellite` | `source, total_detections, high_confidence_detections, high_confidence_percent` |
| `high_confidence/by_date` | `acq_date, high_confidence_detections` |
| `frp_distribution/by_band` | `frp_band, detection_count, average_frp_mw, maximum_frp_mw` |
| `frp_distribution/by_satellite` | `source, frp_band, detection_count, average_frp_mw, maximum_frp_mw` |
| `frp_distribution/by_date` | `acq_date, frp_band, detection_count, average_frp_mw, maximum_frp_mw` |
| `day_night/by_grid` | `grid_latitude, grid_longitude, daynight, detection_count, average_frp_mw, maximum_frp_mw` |
| `day_night/by_satellite` | `source, daynight, detection_count` |
| `high_intensity_hotspots/top20` | `grid_latitude, grid_longitude, qualifying_detections, average_frp_mw, maximum_frp_mw, high_confidence_detections, satellite_source_count` |

Pig FRP bands and the `>= 50 MW` hotspot threshold are project analysis choices, not official NASA severity classifications. Grid coordinates use mathematical `FLOOR`, so e.g. `-0.25` maps to cell `-1`.
