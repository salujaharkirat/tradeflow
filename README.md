# TradeFlow

Real-time trade/quote ingestion and processing pipeline (Kafka + Java 21 + Avro).

## Status
Week 1 — ingestion & schema.

## Architecture
TBD (diagram in Day 6)

## Topic Design

### trades
 - Key: **symbol** All trades in a symbol need to be processed in order. Kafka guarantees order per partition, so keying by symbol puts all of a symbol's trades in one partition and preserves that order.
 - Partitions - **6** Enough to test parallelism to show throughput and observe rebalancing
 cheaply 
 - Retention: Default is 7 days which is fine for now

### quotes
 - Key: **symbol** All trades in a symbol need to be processed in order. Kafka guarantees order per partition, so keying by symbol puts all of a symbol's trades in one partition and preserves that order.
 - Partitions - **6** Enough to test parallelism to show throughput and observe rebalancing
 cheaply 
 - Retention: Default is 7 days which is fine for now

### quotes-dlq
- Key: **symbol**. Poison messages of one symbol do not effect another
- Partitions - **3**. Low volumne but more than 1 so that a stuck consumer does not block
all
- Retention: 14 days. Need to more to inspect

## Schema Evolution
### Part 1
 - eventTime vs ingestTime — exchange time vs. when your producer saw it.
 - sequenceNumber — per-symbol monotonic counter; the basis of gap/duplicate/out-of-order detection.
 - tradeId — the idempotency key for dedupe (with symbol + sequenceNumber as the composite check)
 - All times as long epoch millis, not strings — avoids timezone/parsing bugs downstream

## Producer Config
 - Thread model - One virtual thread per exchange simulator
 - Rate control - Fixed target per exchange(200 trades/second, 400 quotes/second)
 - Exchanges - 3 simulated venues (e.g., XNAS, XNYS, ARCX), one virtual thread each, each publishing for a fixed set of symbols.
 - Symbols - e.g., AAPL, MSFT, GOOG, AMZN, TSLA, NVDA — each exchange publishes a subset as subsets make partition distribution visible
 - Key = symbol
 - Settings
   - acks = all - Leader waits for all ISR(In sync replicas). Trade-off - Slow but no silent loss on leader failure
   - enable.idempotence = true - Prevents duplicate writes on retry. Requires ack=all, retries > 0 and max.in.flight <= 5
   - retries = MAX_VALUE - With idempotence on, retries are safe
   - linger.ms = 5 - Small batching delay -> bigger batches -> higher throughtput
   - batch-size = 32kb -  Too small wasters the linger, too large adds memory/latency
   - compression.type = snappy - Low CPU usage, Trade-off - Extra storage and more bandwidth
   - max.in.flight = 5 - Max parallelism allowed when enable.idempotence = true
   - delivery.timeout.ms = 120000 - Upper bound on the retry window

   - `acks=all` + `enable.idempotence=true` is the pair that gives "no loss + no dupes on retry


## Chaos Injection
TBD

## Verification
TBD

## Decisions & Trade-offs
- In the test, GenericRecord.getSchema() returns the writer schema (v2) after resolution — the reader schema (v1) is what determines which fields are exposed. I assert against the v1 reader schema to prove the new field is invisible to old readers, while the v1 reader still successfully decodes v2 bytes.

## Next
Week 2 — consumers, idempotency, DLQ, rebalancing.
