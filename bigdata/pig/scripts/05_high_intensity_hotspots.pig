CLEAN = LOAD '$CLEAN_INPUT' USING PigStorage(',') AS (
 id:chararray, latitude:double, longitude:double, brightness:double, scan:double, track:double,
 acq_date:chararray, acq_time:chararray, acquired_at:chararray, satellite:chararray,
 instrument:chararray, confidence:chararray, version:chararray, bright_ti5:double,
 frp_mw:double, daynight:chararray, source:chararray, ingested_at:chararray);
HOT = FILTER CLEAN BY frp_mw IS NOT NULL AND frp_mw >= 50.0;
GRID = FOREACH HOT GENERATE (int)FLOOR(latitude) AS grid_latitude, (int)FLOOR(longitude) AS grid_longitude,
 frp_mw, source, confidence;
BY_GRID = GROUP GRID BY (grid_latitude, grid_longitude);
STATS = FOREACH BY_GRID {
 HIGH = FILTER GRID BY LOWER(confidence) == 'h' OR LOWER(confidence) == 'high';
 SOURCES = GROUP GRID BY source;
 GENERATE FLATTEN(group) AS (grid_latitude, grid_longitude), COUNT(GRID) AS qualifying_detections,
  AVG(GRID.frp_mw) AS average_frp_mw, MAX(GRID.frp_mw) AS maximum_frp_mw,
  COUNT(HIGH) AS high_confidence_detections, COUNT(SOURCES) AS satellite_source_count;
};
RANKED = ORDER STATS BY qualifying_detections DESC, maximum_frp_mw DESC, grid_latitude ASC, grid_longitude ASC;
TOP20 = LIMIT RANKED 20;
STORE TOP20 INTO '$OUTPUT/high_intensity_hotspots/top20' USING PigStorage(',');
