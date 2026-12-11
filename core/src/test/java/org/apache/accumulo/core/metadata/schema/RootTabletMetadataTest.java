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
package org.apache.accumulo.core.metadata.schema;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.CharacterCodingException;
import java.util.ArrayList;
import java.util.List;
import java.util.SortedMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.metadata.RootTable;
import org.junit.jupiter.api.Test;

public class RootTabletMetadataTest {

  // Regression test for issue 4971: CharsetDecoder is not thread-safe, so concurrent calls to
  // RootTabletMetadata.update must not share a static CharsetDecoder instance and must decode each
  // thread's UTF-8 entries without IllegalStateException or cross-thread data corruption.
  @Test
  public void testConcurrentUpdate() throws Exception {
    int numThreads = 8;
    int iterationsPerThread = 500;
    ExecutorService executor = Executors.newFixedThreadPool(numThreads);
    CyclicBarrier startBarrier = new CyclicBarrier(numThreads);
    List<Future<?>> futures = new ArrayList<>(numThreads);

    try {
      for (int t = 0; t < numThreads; t++) {
        final int threadId = t;
        futures.add(executor.submit(() -> {
          startBarrier.await(10, TimeUnit.SECONDS);
          String row = RootTable.EXTENT.toMetaRow().toString();
          for (int i = 0; i < iterationsPerThread; i++) {
            RootTabletMetadata rtm = new RootTabletMetadata();
            Mutation m = new Mutation(RootTable.EXTENT.toMetaRow());
            String fam = "fam" + threadId;
            String qual1 = "q-" + threadId + "-" + i;
            String val1 = "val-" + threadId + "-" + i;
            String qual2 = "utf8-\u00e9-\u4e2d-" + i;
            String val2 = "emoji-\uD83D\uDE00-" + threadId + "-" + i;
            m.put(fam, qual1, val1);
            m.put(fam, qual2, val2);

            rtm.update(m);

            SortedMap<Key,Value> kvs = rtm.toKeyValues();
            assertEquals(2, kvs.size());
            assertEquals(new Value(val1), kvs.get(new Key(row, fam, qual1, 1)));
            assertEquals(new Value(val2), kvs.get(new Key(row, fam, qual2, 1)));
          }
          return null;
        }));
      }

      for (Future<?> future : futures) {
        future.get(30, TimeUnit.SECONDS);
      }
    } finally {
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  // Expected behavior from RootTabletMetadata.bytesToUtf8: invalid UTF-8 bytes in column family,
  // column qualifier, or value must throw IllegalArgumentException wrapping
  // CharacterCodingException rather than silently substituting replacement characters.
  @Test
  public void testInvalidUtf8Rejected() {
    byte[] valid = "valid".getBytes(UTF_8);
    byte[][] invalidSequences = {new byte[] {(byte) 0xFF}, // invalid byte
        new byte[] {(byte) 0xC2}, // truncated 2-byte sequence
        new byte[] {(byte) 0x80}, // unexpected continuation byte
        new byte[] {(byte) 0xED, (byte) 0xA0, (byte) 0x80} // UTF-8 encoded lone surrogate
    };

    for (byte[] invalid : invalidSequences) {
      assertInvalidUtf8Throws(invalid, valid, valid);
      assertInvalidUtf8Throws(valid, invalid, valid);
      assertInvalidUtf8Throws(valid, valid, invalid);
    }

    // Verify a valid update still succeeds cleanly after invalid UTF-8 rejections.
    RootTabletMetadata rtm = new RootTabletMetadata();
    Mutation validMutation = new Mutation(RootTable.EXTENT.toMetaRow());
    validMutation.put("fam", "qual", "val");
    rtm.update(validMutation);

    String row = RootTable.EXTENT.toMetaRow().toString();
    SortedMap<Key,Value> kvs = new RootTabletMetadata(rtm.toJson()).toKeyValues();
    assertEquals(1, kvs.size());
    assertEquals(new Value("val"), kvs.get(new Key(row, "fam", "qual", 1)));
  }

  private static void assertInvalidUtf8Throws(byte[] fam, byte[] qual, byte[] val) {
    RootTabletMetadata rtm = new RootTabletMetadata();
    Mutation m = new Mutation(RootTable.EXTENT.toMetaRow());
    m.put(fam, qual, val);
    IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> rtm.update(m));
    assertInstanceOf(CharacterCodingException.class, ex.getCause());
  }

  // Expected behavior from RootTabletMetadata.bytesToUtf8 and toJson: empty qualifier/value and
  // valid multi-byte UTF-8 sequences (2-, 3-, and 4-byte) must round-trip without data loss.
  @Test
  public void testValidUtf8RoundTrip() {
    RootTabletMetadata rtm = new RootTabletMetadata();
    Mutation m = new Mutation(RootTable.EXTENT.toMetaRow());
    String fam = "fam-\u00e9";
    String qual = "qual-\u4e2d-\uD83D\uDE00";
    String val = "val-\u00e9-\u4e2d-\uD83D\uDE00";
    m.put(fam.getBytes(UTF_8), qual.getBytes(UTF_8), val.getBytes(UTF_8));
    m.put("empty".getBytes(UTF_8), new byte[0], new byte[0]);
    rtm.update(m);

    RootTabletMetadata parsed = new RootTabletMetadata(rtm.toJson());
    String row = RootTable.EXTENT.toMetaRow().toString();
    SortedMap<Key,Value> kvs = parsed.toKeyValues();
    assertEquals(2, kvs.size());
    assertEquals(new Value(val), kvs.get(new Key(row, fam, qual, 1)));
    assertEquals(new Value(""), kvs.get(new Key(row, "empty", "", 1)));
  }
}
