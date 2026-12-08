package com.tradeflow.producer;

import org.slf4j.LoggerFactory;

import com.tradeflow.avro.Quote;
import com.tradeflow.avro.Side;
import com.tradeflow.avro.Trade;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;

import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

public class ExchangeSimulator implements Runnable {
  private static final Logger log = LoggerFactory.getLogger((ExchangeSimulator.class));

  private final String exchange;
  private final List<String> symbols;
  private final KafkaProducer<String, Object> producer;
  private final long tradesPerSec;
  private final long quotesPerSec;

  private final java.util.Map<String, Long> tradeSeq = new java.util.concurrent.ConcurrentHashMap<>();
  private final java.util.Map<String, Long> quoteSeq = new java.util.concurrent.ConcurrentHashMap<>();

  public ExchangeSimulator(String exchange, List<String> symbols, String bootstrapServers, String schemaRegistryUrl,
      long tradesPerSec, long quotesPerSec) {
    this.exchange = exchange;
    this.symbols = symbols;
    this.tradesPerSec = tradesPerSec;
    this.quotesPerSec = quotesPerSec;
    Properties props = ProducerConfigFactory.create(bootstrapServers, schemaRegistryUrl);
    this.producer = new KafkaProducer<>(props);
  }

  @Override
  public void run() {
    long tradeIntervalMs = Math.max(1, 1000 / tradesPerSec);
    long quoteIntervalMs = Math.max(1, 1000 / quotesPerSec);
    long lastTrade = 0, lastQuote = 0;

    try {
      while (!Thread.currentThread().isInterrupted()) {
        long now = System.currentTimeMillis();

        if (now - lastTrade >= tradeIntervalMs) {
          sendTrade();
          lastTrade = now;
        }
        if (now - lastQuote >= quoteIntervalMs) {
          sendQuote();
          lastQuote = now;
        }

        Thread.sleep(1);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      boolean interrupted = Thread.interrupted();
      try {
        producer.flush();
      } finally {
        producer.close(java.time.Duration.ofSeconds(10));
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
      log.info("{} stopped", exchange);
    }
  }

  private void sendTrade() {
    String symbol = pick();
    long seq = tradeSeq.merge(symbol, 1L, Long::sum);
    long now = System.currentTimeMillis();

    Trade trade = Trade.newBuilder()
        .setTradeId(UUID.randomUUID().toString())
        .setSymbol(symbol)
        .setExchange(exchange)
        .setPrice(round2(100 + ThreadLocalRandom.current().nextDouble(0, 50)))
        .setQuantity(round2(1 + ThreadLocalRandom.current().nextDouble(0, 500)))
        .setSide(ThreadLocalRandom.current().nextBoolean() ? Side.BUY : Side.SELL)
        .setSequenceNumber(seq)
        .setEventTime(now - ThreadLocalRandom.current().nextLong(0, 3)) // slight jitter
        .setIngestTime(now)
        .build();

    producer.send(new ProducerRecord<>("trades", symbol, trade),
        (md, ex) -> {
          if (ex != null)
            log.warn("trade send failed {}: {}", symbol, ex.toString());
        });
  }

  private void sendQuote() {
    String symbol = pick();
    long seq = quoteSeq.merge(symbol, 1L, Long::sum);
    long now = System.currentTimeMillis();

    double bid = round2(99 + ThreadLocalRandom.current().nextDouble(0, 50));
    Quote quote = Quote.newBuilder()
        .setSymbol(symbol)
        .setBid(bid)
        .setAsk(round2(bid + 0.05))
        .setBidSize(round2(1 + ThreadLocalRandom.current().nextDouble(0, 1000)))
        .setAskSize(round2(1 + ThreadLocalRandom.current().nextDouble(0, 1000)))
        .setSequenceNumber(seq)
        .setEventTime(now)
        .build();

    producer.send(new ProducerRecord<>("quotes", symbol, quote),
        (md, ex) -> {
          if (ex != null)
            log.warn("quote send failed {}: {}", symbol, ex.toString());
        });
  }

  private String pick() {
    return symbols.get(ThreadLocalRandom.current().nextInt(symbols.size()));
  }

  private static double round2(double v) {
    return Math.round(v * 100.0) / 100.0;
  }
}
