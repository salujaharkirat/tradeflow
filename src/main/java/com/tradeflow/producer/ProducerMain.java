package com.tradeflow.producer;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class ProducerMain {

  public static void main(String[] args) throws Exception {
    String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
    String registry = System.getenv().getOrDefault("SCHEMA_REGISTRY_URL", "http://localhost:8081");
    long durationSec = Long.parseLong(System.getenv().getOrDefault("DURATION_SEC", "20"));
    long tradesPerSecPerExchange = Long.parseLong(System.getenv().getOrDefault("TRADES_PER_SEC", "200"));
    long quotesPerSecPerExchange = Long.parseLong(System.getenv().getOrDefault("QUOTES_PER_SEC", "400"));

    List<String> symbols = List.of("AAPL", "MSFT", "GOOG", "AMZN", "TSLA", "NVDA");
    List<String> exchanges = List.of("XNAS", "XNYS", "ARCX");

    ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
    for (String ex : exchanges) {
      pool.submit(new ExchangeSimulator(ex, symbols, bootstrap, registry,
          tradesPerSecPerExchange, quotesPerSecPerExchange));
    }

    System.out.printf("Running %d exchanges for %d s (trades %d/s, quotes %d/s per exchange)%n",
        exchanges.size(), durationSec, tradesPerSecPerExchange, quotesPerSecPerExchange);
    Thread.sleep(durationSec * 1000);

    pool.shutdownNow();
    pool.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS);
    System.out.println("Producer run complete.");
  }
}