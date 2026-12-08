package com.tradeflow.producer;

import java.util.Properties;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;

public final class ProducerConfigFactory {
  private ProducerConfigFactory() {
  }

  public static Properties create(String bootstrapServers, String schemaRegistryUrl) {
    Properties p = new Properties();

    // Connection
    p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
    p.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);

    // Durability / Correctness
    p.put(ProducerConfig.ACKS_CONFIG, "all");
    p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    p.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);

    // Throughput / Batching ---
    p.put(ProducerConfig.LINGER_MS_CONFIG, 5); // small wait to fill batches
    p.put(ProducerConfig.BATCH_SIZE_CONFIG, 32 * 1024); // 32 KB
    p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy"); // CPU vs. network trade-off
    p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5); // safe with idempotence

    // --- delivery timeout ---
    p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);

    return p;

  }
}
