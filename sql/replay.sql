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
    change_pct DOUBLE, processed_ms BIGINT) WITH ('connector'='kafka','topic'='market.replay.indicators','properties.bootstrap.servers'='localhost:19092','format'='json','sink.delivery-guarantee'='at-least-once');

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
           SELECT instrument, mode, run_id, source, window_start, window_end,
             MAX(price) AS high, MIN(price) AS low, SUM(quantity) AS volume,
             COUNT(*) AS trade_count, AVG(price) AS average_price
           FROM trade_windows GROUP BY instrument, mode, run_id, source, window_start, window_end;

CREATE TEMPORARY VIEW window_open AS SELECT * FROM (
           SELECT instrument,mode,run_id,source,window_start,window_end,price,
             ROW_NUMBER() OVER (PARTITION BY instrument,mode,run_id,source,window_start,window_end
               ORDER BY event_time ASC, event_id ASC) AS rn FROM trade_windows) WHERE rn=1;

CREATE TEMPORARY VIEW window_close AS SELECT * FROM (
           SELECT instrument,mode,run_id,source,window_start,window_end,price,
             ROW_NUMBER() OVER (PARTITION BY instrument,mode,run_id,source,window_start,window_end
               ORDER BY event_time DESC, event_id DESC) AS rn FROM trade_windows) WHERE rn=1;

CREATE TEMPORARY VIEW candles AS
           SELECT s.*, o.price AS open_price, c.price AS close_price,
              100.0*(c.price-o.price)/o.price AS change_pct
           FROM window_stats s JOIN window_open o
             ON s.instrument=o.instrument AND s.mode=o.mode AND s.run_id=o.run_id
             AND s.source=o.source AND s.window_start=o.window_start AND s.window_end=o.window_end
           JOIN window_close c
             ON s.instrument=c.instrument AND s.mode=c.mode AND s.run_id=c.run_id
             AND s.source=c.source AND s.window_start=c.window_start AND s.window_end=c.window_end;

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
             volume,trade_count,average_price,change_pct,CAST(UNIX_TIMESTAMP()*1000 AS BIGINT) FROM candles;
INSERT INTO indicators_out SELECT
             MD5(CONCAT(source,instrument,mode,run_id,CAST(window_start AS STRING),'sma5')),
             instrument,mode,run_id,source,CAST(UNIX_TIMESTAMP(CAST(window_start AS STRING))*1000 AS BIGINT),CAST(UNIX_TIMESTAMP(CAST(window_end AS STRING))*1000 AS BIGINT),'sma5',
             CAST(NULL AS DOUBLE),CAST(NULL AS DOUBLE),CAST(NULL AS DOUBLE),CAST(NULL AS DOUBLE),
             SUM(quantity),COUNT(*),AVG(price),CAST(NULL AS DOUBLE),CAST(UNIX_TIMESTAMP()*1000 AS BIGINT)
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
INSERT INTO alerts_out SELECT MD5(CONCAT(event_id,mode,run_id,'spread-v1')),
             instrument,mode,run_id,source,event_ms,'spread-v1','warning',
             10000.0*(ask-bid)/((ask+bid)/2),CAST(30.0 AS DOUBLE),
             (ask+bid)/2,CAST(UNIX_TIMESTAMP()*1000 AS BIGINT) FROM accepted WHERE event_type='quote'
             AND 10000.0*(ask-bid)/((ask+bid)/2)>=30.0;
END;
