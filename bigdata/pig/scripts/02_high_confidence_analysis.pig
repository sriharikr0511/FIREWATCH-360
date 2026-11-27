CLEAN = LOAD '$CLEAN_INPUT' USING PigStorage(',') AS (
 id:chararray, latitude:double, longitude:double, brightness:double, scan:double, track:double,
 acq_date:chararray, acq_time:chararray, acquired_at:chararray, satellite:chararray,
 instrument:chararray, confidence:chararray, version:chararray, bright_ti5:double,
 frp_mw:double, daynight:chararray, source:chararray, ingested_at:chararray);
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
