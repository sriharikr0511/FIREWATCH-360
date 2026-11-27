CLEAN = LOAD '$CLEAN_INPUT' USING PigStorage(',') AS (
 id:chararray, latitude:double, longitude:double, brightness:double, scan:double, track:double,
 acq_date:chararray, acq_time:chararray, acquired_at:chararray, satellite:chararray,
 instrument:chararray, confidence:chararray, version:chararray, bright_ti5:double,
 frp_mw:double, daynight:chararray, source:chararray, ingested_at:chararray);
OBS = FILTER CLEAN BY (daynight == 'D' OR daynight == 'N');
GRID = FOREACH OBS GENERATE (int)FLOOR(latitude) AS grid_latitude, (int)FLOOR(longitude) AS grid_longitude,
 daynight, frp_mw, source;
BY_GRID = GROUP GRID BY (grid_latitude, grid_longitude, daynight);
GRID_STATS = FOREACH BY_GRID GENERATE FLATTEN(group) AS (grid_latitude, grid_longitude, daynight),
 COUNT(GRID) AS detection_count, AVG(GRID.frp_mw) AS average_frp_mw, MAX(GRID.frp_mw) AS maximum_frp_mw;
BY_SOURCE = GROUP OBS BY (source, daynight);
SOURCE_STATS = FOREACH BY_SOURCE GENERATE FLATTEN(group) AS (source, daynight), COUNT(OBS) AS detection_count;
STORE GRID_STATS INTO '$OUTPUT/day_night/by_grid' USING PigStorage(',');
STORE SOURCE_STATS INTO '$OUTPUT/day_night/by_satellite' USING PigStorage(',');
