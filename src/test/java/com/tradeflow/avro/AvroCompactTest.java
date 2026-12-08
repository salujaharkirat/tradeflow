package com.tradeflow.avro;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.*;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;

import static org.junit.jupiter.api.Assertions.*;

class AvroCompatTest {

  @Test
  void v1ReaderReadsV2Data() throws Exception {
    // v2 writer schema (with the new 'venue' field)
    Schema v2 = new Schema.Parser().parse(
        new java.io.File("docs/schemas/trade_v2.avsc"));

    // build a v2 record using the generic API
    GenericRecord rec = new GenericData.Record(v2);
    rec.put("tradeId", "T1");
    rec.put("symbol", "AAPL");
    rec.put("exchange", "NASDAQ");
    rec.put("price", 100.0);
    rec.put("quantity", 10.0);
    rec.put("side", new GenericData.EnumSymbol(
        v2.getField("side").schema(), "BUY"));
    rec.put("sequenceNumber", 1L);
    rec.put("eventTime", 1_700_000_000_000L);
    rec.put("ingestTime", 1_700_000_000_100L);
    rec.put("venue", "XNAS");

    // write with v2
    var out = new ByteArrayOutputStream();
    DatumWriter<GenericRecord> writer = new SpecificDatumWriter<>(v2);
    BinaryEncoder enc = EncoderFactory.get().binaryEncoder(out, null);
    writer.write(rec, enc);
    enc.flush();

    // read with v1 (no 'venue' field) — should succeed, venue ignored
    var v1 = new Schema.Parser().parse(
        new java.io.File("src/main/avro/trade.avsc"));
    DatumReader<GenericRecord> reader = new SpecificDatumReader<>(v1);
    GenericRecord read = reader.read(null,
        DecoderFactory.get().binaryDecoder(out.toByteArray(), null));

    assertEquals("AAPL", read.get("symbol").toString());
    assertEquals(1L, read.get("sequenceNumber"));
    assertNull(v1.getField("venue")); // v1 has no venue
    assertTrue(v1.getFields().stream().noneMatch(f -> f.name().equals("venue")));
  }
}