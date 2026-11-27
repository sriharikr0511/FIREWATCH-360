CLEAN = LOAD '$CLEAN_INPUT' USING PigStorage(',') AS (
 id:chararray, latitude:double, longitude:double, brightness:double, scan:double, track:double,
 acq_date:chararray, acq_time:chararray, acquired_at:chararray, satellite:chararray,
 instrument:chararray, confidence:chararray, version:chararray, bright_ti5:double,
 frp_mw:double, daynight:chararray, source:chararray, ingested_at:chararray);
MEASURED = FILTER CLEAN BY frp_mw IS NOT NULL AND frp_mw >= 0.0;
BANDS = FOREACH MEASURED GENERATE source, acq_date, frp_mw,
 (frp_mw < 20.0 ? '0-20 MW' : (frp_mw < 50.0 ? '20-50 MW' : (frp_mw < 100.0 ? '50-100 MW' : '100+ MW'))) AS frp_band;
BY_BAND = GROUP BANDS BY frp_band;
STATS_BAND = FOREACH BY_BAND GENERATE group AS frp_band, COUNT(BANDS) AS detection_count, AVG(BANDS.frp_mw) AS average_frp_mw, MAX(BANDS.frp_mw) AS maximum_frp_mw;
BY_SOURCE = GROUP BANDS BY (source, frp_band);
STATS_SOURCE = FOREACH BY_SOURCE GENERATE FLATTEN(group) AS (source, frp_band), COUNT(BANDS) AS detection_count, AVG(BANDS.frp_mw) AS average_frp_mw, MAX(BANDS.frp_mw) AS maximum_frp_mw;
BY_DATE = GROUP BANDS BY (acq_date, frp_band);
STATS_DATE = FOREACH BY_DATE GENERATE FLATTEN(group) AS (acq_date, frp_band), COUNT(BANDS) AS detection_count, AVG(BANDS.frp_mw) AS average_frp_mw, MAX(BANDS.frp_mw) AS maximum_frp_mw;
STORE STATS_BAND INTO '$OUTPUT/frp_distribution/by_band' USING PigStorage(',');
STORE STATS_SOURCE INTO '$OUTPUT/frp_distribution/by_satellite' USING PigStorage(',');
STORE STATS_DATE INTO '$OUTPUT/frp_distribution/by_date' USING PigStorage(',');
