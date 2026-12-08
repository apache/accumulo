/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.accumulo.core.bloomfilter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.BitSet;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

/**
 * A bloom filter's bits are deserialized from the RFile that carries them, and an RFile can reach a
 * server through a bulk import, which any user holding the table's import permission may perform. The
 * stream must therefore not be able to carry any class other than the filter's own BitSet.
 */
public class BloomFilterDeserializationTest {

  private static final AtomicInteger MATERIALIZED = new AtomicInteger();

  /** Stands in for a deserialization payload: it runs while the stream is being read. */
  public static class Payload implements Serializable {

    private static final long serialVersionUID = 1L;

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
      MATERIALIZED.incrementAndGet();
      in.defaultReadObject();
    }
  }

  /** A filter's header, exactly as {@link Filter#write} writes it, followed by an arbitrary payload. */
  private static byte[] filterWithPayload(Object payload) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(bytes);
    out.writeInt(-2); // Filter.VERSION
    out.writeInt(3); // nbHash
    out.writeByte(0); // hashType
    out.writeInt(64); // vectorSize
    ByteArrayOutputStream payloadBytes = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(payloadBytes)) {
      oos.writeObject(payload);
    }
    out.write(payloadBytes.toByteArray());
    out.flush();
    return bytes.toByteArray();
  }

  @Test
  public void testPayloadIsNotDeserialized() throws IOException {
    MATERIALIZED.set(0);
    byte[] bytes = filterWithPayload(new Payload());
    BloomFilter filter = new BloomFilter();
    assertThrows(IOException.class,
        () -> filter.readFields(new DataInputStream(new ByteArrayInputStream(bytes))),
        "a stream that is not a BitSet must be refused");
    assertEquals(0, MATERIALIZED.get(), "the payload must not be deserialized");
  }

  @Test
  public void testBitSetStillReads() throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    BloomFilter written = new BloomFilter(64, 3, 0);
    written.bits = new BitSet(64);
    written.bits.set(3);
    written.bits.set(17);
    try (DataOutputStream out = new DataOutputStream(bytes)) {
      written.write(out);
    }
    BloomFilter read = new BloomFilter();
    read.readFields(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    assertEquals(written.bits, read.bits, "a real bloom filter must still be readable");
  }
}
