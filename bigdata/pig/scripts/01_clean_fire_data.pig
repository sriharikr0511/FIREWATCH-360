/* Input is the normalized 18-column FIREWATCH landing CSV. */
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
 AND latitude >= -90.0 AND latitude <= 90.0
 AND longitude >= -180.0 AND longitude <= 180.0
 AND acq_date MATCHES '\\d{4}-\\d{2}-\\d{2}'
 AND acq_time MATCHES '\\d{4}'
 AND id IS NOT NULL AND id != '' AND source IS NOT NULL AND source != ''
 AND acquired_at IS NOT NULL AND acquired_at MATCHES '\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}.*';
INVALID = FILTER CASTED BY latitude IS NULL OR longitude IS NULL
 OR latitude < -90.0 OR latitude > 90.0
 OR longitude < -180.0 OR longitude > 180.0
 OR acq_date IS NULL OR NOT (acq_date MATCHES '\\d{4}-\\d{2}-\\d{2}')
 OR acq_time IS NULL OR NOT (acq_time MATCHES '\\d{4}')
 OR id IS NULL OR id == '' OR source IS NULL OR source == '' OR acquired_at IS NULL OR NOT (acquired_at MATCHES '\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}.*');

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
