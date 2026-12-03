SET 'execution.target' = 'remote';

SET 'rest.address' = 'jobmanager';

SET 'parallelism.default' = '1';

SET 'table.local-time-zone' = 'UTC';

SET 'pipeline.name' = 'market-replay-analytics';

SET 'execution.checkpointing.interval' = '15s';

SET 'state.checkpoints.dir' = 'file:///checkpoints';

SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';

SET 'table.exec.source.idle-timeout' = '10s';

SET 'table.exec.state.ttl' = '24h';

CREATE TABLE raw_events (schema_version INT, event_id STRING, event_type STRING, event_ms BIGINT,
    ingested_ms BIGINT, published_ms BIGINT, instrument STRING, price DOUBLE, quantity DOUBLE,
    bid DOUBLE, ask DOUBLE, currency STRING, source STRING, mode STRING, run_id STRING, feed_delay STRING, event_time AS TO_TIMESTAMP_LTZ(event_ms, 3), processing_time AS PROCTIME(), WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND) WITH ('connector'='kafka','topic'='market.replay.raw','properties.bootstrap.servers'='localhost:19092','format'='json','properties.group.id'='flink-replay','scan.startup.mode'='earliest-offset','json.ignore-parse-errors'='false');

CREATE TABLE normalized_out (schema_version INT, event_id STRING, event_type STRING, event_ms BIGINT,
    ingested_ms BIGINT, published_ms BIGINT, instrument STRING, price DOUBLE, quantity DOUBLE,
    bid DOUBLE, ask DOUBLE, currency STRING, source STRING, mode STRING, run_id STRING, feed_delay STRING) WITH ('connector'='kafka','topic'='market.replay.normalized','properties.bootstrap.servers'='localhost:19092','format'='json','sink.delivery-guarantee'='at-least-once');

CREATE TABLE indicators_out (record_id STRING, instrument STRING, mode STRING, run_id STRING, source STRING,
    window_ms BIGINT, end_ms BIGINT, indicator_type STRING, open_price DOUBLE, high DOUBLE,
    low DOUBLE, close_price DOUBLE, volume DOUBLE, trade_count BIGINT, average_price DOUBLE,
    change_pct DOUBLE, processed_ms BIGINT, vwap DOUBLE, volume_baseline DOUBLE,
    relative_volume DOUBLE, baseline_count BIGINT) WITH ('connector'='kafka','topic'='market.replay.indicators','properties.bootstrap.servers'='localhost:19092','format'='json','sink.delivery-guarantee'='at-least-once');

CREATE TABLE alerts_out (alert_id STRING, instrument STRING, mode STRING, run_id STRING, source STRING,
    event_ms BIGINT, rule_id STRING, severity STRING, observed_value DOUBLE, threshold_value DOUBLE,
    reference_value DOUBLE, created_ms BIGINT) WITH ('connector'='kafka','topic'='market.replay.alerts','properties.bootstrap.servers'='localhost:19092','format'='json','sink.delivery-guarantee'='at-least-once');

CREATE TABLE quality_out (event_id STRING, instrument STRING, mode STRING, run_id STRING, source STRING,
    event_ms BIGINT, reason STRING, observed_ms BIGINT) WITH ('connector'='kafka','topic'='market.replay.quality','properties.bootstrap.servers'='localhost:19092','format'='json','sink.delivery-guarantee'='at-least-once');

CREATE TEMPORARY VIEW deduplicated AS SELECT * FROM (
             SELECT *, ROW_NUMBER() OVER (PARTITION BY mode, run_id, event_id
               ORDER BY processing_time ASC) AS duplicate_rank FROM raw_events
           ) WHERE duplicate_rank = 1;

CREATE TEMPORARY VIEW accepted AS SELECT * FROM deduplicated
           WHERE (CURRENT_WATERMARK(event_time) IS NULL OR event_time > CURRENT_WATERMARK(event_time))
           AND instrument <> '__watermark__'
           AND ((event_type='trade' AND price>0 AND quantity>=0)
             OR (event_type='quote' AND bid>0 AND ask>=bid));

CREATE TEMPORARY VIEW trade_windows AS
           SELECT * FROM TABLE(TUMBLE(TABLE accepted, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
           WHERE event_type='trade' ;

CREATE TEMPORARY VIEW window_stats AS
           SELECT instrument, mode, run_id, source, window_start, window_end, window_time,
             MAX(price) AS high, MIN(price) AS low, SUM(quantity) AS volume,
             COUNT(*) AS trade_count, AVG(price) AS average_price,
             SUM(price*quantity)/NULLIF(SUM(quantity),0) AS vwap,
             MIN(CONCAT(LPAD(CAST(event_ms AS STRING),20,'0'), RPAD(event_id,256,' '),CAST(price AS STRING))) AS first_trade,
             MAX(CONCAT(LPAD(CAST(event_ms AS STRING),20,'0'), RPAD(event_id,256,' '),CAST(price AS STRING))) AS last_trade
           FROM trade_windows GROUP BY instrument, mode, run_id, source, window_start, window_end, window_time;

CREATE TEMPORARY VIEW candles AS
           SELECT *, CAST(SUBSTRING(first_trade,277) AS DOUBLE) AS open_price,
             CAST(SUBSTRING(last_trade,277) AS DOUBLE) AS close_price,
             100.0*(CAST(SUBSTRING(last_trade,277) AS DOUBLE)-CAST(SUBSTRING(first_trade,277) AS DOUBLE))
                /CAST(SUBSTRING(first_trade,277) AS DOUBLE) AS change_pct
           FROM window_stats;

CREATE TEMPORARY VIEW volume_history AS
           SELECT *, SUM(volume) OVER w - volume AS preceding_volume,
             COUNT(*) OVER w - 1 AS baseline_count
           FROM candles WINDOW w AS (PARTITION BY instrument,mode,run_id,source
             ORDER BY window_time ROWS BETWEEN 5 PRECEDING AND CURRENT ROW);

CREATE TEMPORARY VIEW enriched_candles AS
           SELECT *, preceding_volume/NULLIF(CAST(baseline_count AS DOUBLE),0) AS volume_baseline,
             CASE WHEN baseline_count>=3 AND preceding_volume>0
               THEN volume*baseline_count/preceding_volume ELSE CAST(NULL AS DOUBLE) END AS relative_volume
           FROM volume_history;

EXECUTE STATEMENT SET BEGIN
INSERT INTO normalized_out SELECT schema_version,event_id,event_type,event_ms,ingested_ms,published_ms,instrument,price,quantity,bid,ask,currency,source,mode,run_id,feed_delay FROM accepted;
INSERT INTO quality_out SELECT event_id,instrument,mode,run_id,source,event_ms,
             CASE WHEN event_time <= CURRENT_WATERMARK(event_time) THEN 'late_event'
                  WHEN event_type='quote' AND ask<bid THEN 'crossed_quote'
                  ELSE 'invalid_value' END, CAST(UNIX_TIMESTAMP()*1000 AS BIGINT)
           FROM deduplicated WHERE instrument <> '__watermark__' AND
             (event_time <= CURRENT_WATERMARK(event_time) OR
              NOT ((event_type='trade' AND price>0 AND quantity>=0) OR
                   (event_type='quote' AND bid>0 AND ask>=bid)));
INSERT INTO indicators_out SELECT MD5(CONCAT(source,instrument,mode,run_id,CAST(window_start AS STRING),'ohlc')),instrument,mode,run_id,source,
             CAST(UNIX_TIMESTAMP(CAST(window_start AS STRING))*1000 AS BIGINT),CAST(UNIX_TIMESTAMP(CAST(window_end AS STRING))*1000 AS BIGINT),'ohlc',open_price,high,low,close_price,
             volume,trade_count,average_price,change_pct,CAST(UNIX_TIMESTAMP()*1000 AS BIGINT),vwap,volume_baseline,
             relative_volume,baseline_count FROM enriched_candles;
INSERT INTO indicators_out SELECT
             MD5(CONCAT(source,instrument,mode,run_id,CAST(window_start AS STRING),'sma5')),
             instrument,mode,run_id,source,CAST(UNIX_TIMESTAMP(CAST(window_start AS STRING))*1000 AS BIGINT),CAST(UNIX_TIMESTAMP(CAST(window_end AS STRING))*1000 AS BIGINT),'sma5',
             CAST(NULL AS DOUBLE),CAST(NULL AS DOUBLE),CAST(NULL AS DOUBLE),CAST(NULL AS DOUBLE),
             SUM(quantity),COUNT(*),AVG(price),CAST(NULL AS DOUBLE),CAST(UNIX_TIMESTAMP()*1000 AS BIGINT),
             SUM(price*quantity)/NULLIF(SUM(quantity),0),CAST(NULL AS DOUBLE),CAST(NULL AS DOUBLE),CAST(NULL AS BIGINT)
           FROM TABLE(HOP(TABLE accepted, DESCRIPTOR(event_time), INTERVAL '1' MINUTE, INTERVAL '5' MINUTE))
           WHERE event_type='trade' GROUP BY instrument,mode,run_id,source,window_start,window_end;
INSERT INTO alerts_out SELECT
             MD5(CONCAT(source,instrument,mode,run_id,CAST(window_start AS STRING),'price-v1')),
             instrument,mode,run_id,source,CAST(UNIX_TIMESTAMP(CAST(window_end AS STRING))*1000 AS BIGINT),'price-change-v1',
             CASE WHEN ABS(change_pct)>=3.0 THEN 'critical' ELSE 'warning' END,
             ABS(change_pct),CAST(1.5 AS DOUBLE),open_price,CAST(UNIX_TIMESTAMP()*1000 AS BIGINT)
           FROM candles WHERE ABS(change_pct)>=1.5;
INSERT INTO alerts_out SELECT
             MD5(CONCAT(source,instrument,mode,run_id,CAST(window_start AS STRING),'volume-v1')),
             instrument,mode,run_id,source,CAST(UNIX_TIMESTAMP(CAST(window_end AS STRING))*1000 AS BIGINT),'volume-v1','warning',
             volume,CAST(20000.0 AS DOUBLE),CAST(NULL AS DOUBLE),CAST(UNIX_TIMESTAMP()*1000 AS BIGINT)
           FROM candles WHERE volume>=20000.0;
INSERT INTO alerts_out SELECT
             MD5(CONCAT(source,instrument,mode,run_id,CAST(window_start AS STRING),'relative-volume-v1')),
             instrument,mode,run_id,source,CAST(UNIX_TIMESTAMP(CAST(window_end AS STRING))*1000 AS BIGINT),'relative-volume-v1','warning',
             relative_volume,CAST(3.0 AS DOUBLE),volume_baseline,CAST(UNIX_TIMESTAMP()*1000 AS BIGINT)
           FROM enriched_candles WHERE relative_volume>=3.0;
INSERT INTO alerts_out SELECT MD5(CONCAT(event_id,mode,run_id,'spread-v1')),
             instrument,mode,run_id,source,event_ms,'spread-v1','warning',
             10000.0*(ask-bid)/((ask+bid)/2),CAST(30.0 AS DOUBLE),
             (ask+bid)/2,CAST(UNIX_TIMESTAMP()*1000 AS BIGINT) FROM accepted WHERE event_type='quote'
             AND 10000.0*(ask-bid)/((ask+bid)/2)>=30.0;
END;
