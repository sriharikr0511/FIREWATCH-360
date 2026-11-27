/* Master DAG for five standalone operations:
   01_clean_fire_data.pig; 02_high_confidence_analysis.pig;
   03_frp_distribution.pig; 04_day_night_analysis.pig;
   05_high_intensity_hotspots.pig.
   All stores below share canonical in-memory Pig aliases so this is one batch plan. */
RAW = LOAD '$INPUT' USING PigStorage(',') AS (
 id:chararray, latitude:chararray, longitude:chararray, brightness:chararray,
 scan:chararray, track:chararray, acq_date:chararray, acq_time:chararray,
 acquired_at:chararray, satellite:chararray, instrument:chararray,
 confidence:chararray, version:chararray, bright_ti5:chararray,
 frp:chararray, daynight:chararray, source:chararray, ingested_at:chararray);
NO_HEADER = FILTER RAW BY latitude IS NOT NULL AND latitude != 'latitude' AND longitude != 'longitude' AND acq_date != 'acq_date';
REPEATED_HEADERS = FILTER RAW BY latitude == 'latitude' AND longitude == 'longitude' AND acq_date == 'acq_date';
CASTED = FOREACH NO_HEADER GENERATE id,
 (double)latitude AS latitude, (double)longitude AS longitude,
 (double)brightness AS brightness, (double)scan AS scan, (double)track AS track,
 acq_date, acq_time, acquired_at, satellite, instrument, confidence, version,
 (double)bright_ti5 AS bright_ti5, frp AS frp_raw, (double)frp AS parsed_frp,
 daynight, source, ingested_at;
VALID = FILTER CASTED BY latitude IS NOT NULL AND longitude IS NOT NULL
 AND latitude >= -90.0 AND latitude <= 90.0 AND longitude >= -180.0 AND longitude <= 180.0
 AND acq_date MATCHES '\\d{4}-\\d{2}-\\d{2}' AND acq_time MATCHES '\\d{4}'
 AND source IS NOT NULL AND source != '' AND id IS NOT NULL AND id != ''
 AND acquired_at IS NOT NULL AND acquired_at MATCHES '\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}.*';
INVALID = FILTER CASTED BY latitude IS NULL OR longitude IS NULL
 OR latitude < -90.0 OR latitude > 90.0 OR longitude < -180.0 OR longitude > 180.0
 OR acq_date IS NULL OR NOT (acq_date MATCHES '\\d{4}-\\d{2}-\\d{2}')
 OR acq_time IS NULL OR NOT (acq_time MATCHES '\\d{4}')
 OR source IS NULL OR source == '' OR id IS NULL OR id == '' OR acquired_at IS NULL OR NOT (acquired_at MATCHES '\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}.*');
BY_ID = GROUP VALID BY id;
DEDUP = FOREACH BY_ID {
 SORTED = ORDER VALID BY ingested_at DESC;
 FIRST = LIMIT SORTED 1;
 GENERATE FLATTEN(FIRST);
};
DUP_COUNTS = FOREACH BY_ID GENERATE group AS id, (COUNT(VALID) - 1) AS duplicate_rows;
DUPLICATES = FILTER DUP_COUNTS BY duplicate_rows > 0;
CLEAN = FOREACH DEDUP GENERATE id, latitude, longitude, brightness, scan, track,
 acq_date, acq_time, acquired_at, satellite, instrument, confidence, version,
 bright_ti5, (parsed_frp >= 0.0 ? parsed_frp : null) AS frp_mw:double,
 daynight, source, ingested_at;
INVALID_FRP = FILTER DEDUP BY parsed_frp IS NULL OR parsed_frp < 0.0;
INVALID_FRP_OUT = FOREACH INVALID_FRP GENERATE id, latitude, longitude, acq_date, acq_time, satellite, source, confidence, frp_raw;
STORE CLEAN INTO '$OUTPUT/clean_detections' USING PigStorage(',');
STORE INVALID INTO '$OUTPUT/invalid_records' USING PigStorage(',');
STORE INVALID_FRP_OUT INTO '$OUTPUT/invalid_frp' USING PigStorage(',');
STORE DUPLICATES INTO '$OUTPUT/duplicates' USING PigStorage(',');
STORE REPEATED_HEADERS INTO '$OUTPUT/repeated_headers' USING PigStorage(',');

HIGH = FILTER CLEAN BY LOWER(confidence) == 'h' OR LOWER(confidence) == 'high';
BY_SOURCE = GROUP CLEAN BY source;
SOURCE_STATS = FOREACH BY_SOURCE {
 H = FILTER CLEAN BY LOWER(confidence) == 'h' OR LOWER(confidence) == 'high';
 GENERATE group AS source, COUNT(CLEAN) AS total_detections, COUNT(H) AS high_confidence_detections,
  (COUNT(H) == 0 ? 0.0 : ((double)COUNT(H) * 100.0 / (double)COUNT(CLEAN))) AS high_confidence_percent;
};
BY_DATE = GROUP HIGH BY acq_date;
DATE_STATS = FOREACH BY_DATE GENERATE group AS acq_date, COUNT(HIGH) AS high_confidence_detections;
STORE HIGH INTO '$OUTPUT/high_confidence/observations' USING PigStorage(',');
STORE SOURCE_STATS INTO '$OUTPUT/high_confidence/by_satellite' USING PigStorage(',');
STORE DATE_STATS INTO '$OUTPUT/high_confidence/by_date' USING PigStorage(',');

MEASURED = FILTER CLEAN BY frp_mw IS NOT NULL AND frp_mw >= 0.0;
BANDS = FOREACH MEASURED GENERATE source, acq_date, frp_mw,
 (frp_mw < 20.0 ? '0-20 MW' : (frp_mw < 50.0 ? '20-50 MW' : (frp_mw < 100.0 ? '50-100 MW' : '100+ MW'))) AS frp_band;
BY_BAND = GROUP BANDS BY frp_band;
STATS_BAND = FOREACH BY_BAND GENERATE group AS frp_band, COUNT(BANDS) AS detection_count, AVG(BANDS.frp_mw) AS average_frp_mw, MAX(BANDS.frp_mw) AS maximum_frp_mw;
BY_FRP_SOURCE = GROUP BANDS BY (source, frp_band);
STATS_SOURCE = FOREACH BY_FRP_SOURCE GENERATE FLATTEN(group) AS (source, frp_band), COUNT(BANDS) AS detection_count, AVG(BANDS.frp_mw) AS average_frp_mw, MAX(BANDS.frp_mw) AS maximum_frp_mw;
BY_FRP_DATE = GROUP BANDS BY (acq_date, frp_band);
STATS_DATE = FOREACH BY_FRP_DATE GENERATE FLATTEN(group) AS (acq_date, frp_band), COUNT(BANDS) AS detection_count, AVG(BANDS.frp_mw) AS average_frp_mw, MAX(BANDS.frp_mw) AS maximum_frp_mw;
STORE STATS_BAND INTO '$OUTPUT/frp_distribution/by_band' USING PigStorage(',');
STORE STATS_SOURCE INTO '$OUTPUT/frp_distribution/by_satellite' USING PigStorage(',');
STORE STATS_DATE INTO '$OUTPUT/frp_distribution/by_date' USING PigStorage(',');

DAY_NIGHT = FILTER CLEAN BY daynight == 'D' OR daynight == 'N';
GRID = FOREACH DAY_NIGHT GENERATE (int)FLOOR(latitude) AS grid_latitude, (int)FLOOR(longitude) AS grid_longitude, daynight, frp_mw, source;
BY_GRID = GROUP GRID BY (grid_latitude, grid_longitude, daynight);
GRID_STATS = FOREACH BY_GRID GENERATE FLATTEN(group) AS (grid_latitude, grid_longitude, daynight), COUNT(GRID) AS detection_count, AVG(GRID.frp_mw) AS average_frp_mw, MAX(GRID.frp_mw) AS maximum_frp_mw;
BY_DN_SOURCE = GROUP DAY_NIGHT BY (source, daynight);
DN_SOURCE_STATS = FOREACH BY_DN_SOURCE GENERATE FLATTEN(group) AS (source, daynight), COUNT(DAY_NIGHT) AS detection_count;
STORE GRID_STATS INTO '$OUTPUT/day_night/by_grid' USING PigStorage(',');
STORE DN_SOURCE_STATS INTO '$OUTPUT/day_night/by_satellite' USING PigStorage(',');

HOT = FILTER CLEAN BY frp_mw IS NOT NULL AND frp_mw >= 50.0;
HOT_GRID = FOREACH HOT GENERATE (int)FLOOR(latitude) AS grid_latitude, (int)FLOOR(longitude) AS grid_longitude, frp_mw, source, confidence;
BY_HOT_GRID = GROUP HOT_GRID BY (grid_latitude, grid_longitude);
HOT_STATS = FOREACH BY_HOT_GRID {
 HIGH = FILTER HOT_GRID BY LOWER(confidence) == 'h' OR LOWER(confidence) == 'high';
 SOURCES = DISTINCT HOT_GRID.source;
 GENERATE FLATTEN(group) AS (grid_latitude, grid_longitude), COUNT(HOT_GRID) AS qualifying_detections,
  AVG(HOT_GRID.frp_mw) AS average_frp_mw, MAX(HOT_GRID.frp_mw) AS maximum_frp_mw,
  COUNT(HIGH) AS high_confidence_detections, COUNT(SOURCES) AS satellite_source_count;
};
RANKED = ORDER HOT_STATS BY qualifying_detections DESC, maximum_frp_mw DESC, grid_latitude ASC, grid_longitude ASC;
TOP20 = LIMIT RANKED 20;
STORE TOP20 INTO '$OUTPUT/high_intensity_hotspots/top20' USING PigStorage(',');
