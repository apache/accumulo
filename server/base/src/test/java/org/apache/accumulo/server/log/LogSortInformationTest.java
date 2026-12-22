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
package org.apache.accumulo.server.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.UUID;

import org.junit.jupiter.api.Test;

class LogSortInformationTest {

  @Test
  void roundTrip() {
    UUID sortId = UUID.randomUUID();
    LogSortInformation work = new LogSortInformation(sortId, DfsWalProvider.PROVIDER_ID,
        "memory://wal/log?id=" + sortId + "&pipe=one|two",
        "hdfs://nn/recovery/sorted?note=one|two");

    assertEquals(work, LogSortInformation.deserialize(work.serialize()));
  }

  @Test
  void usesFourFieldsWithoutVersionPrefix() {
    UUID sortId = UUID.randomUUID();
    var work = new LogSortInformation(sortId, DfsWalProvider.PROVIDER_ID, "source", "destination");
    String payload = sortId + "|accumulo.dfs|c291cmNl|ZGVzdGluYXRpb24";
    assertEquals(payload, work.serialize());
    assertEquals(work, LogSortInformation.deserialize(payload));
    assertThrows(IllegalArgumentException.class,
        () -> LogSortInformation.deserialize("v2|" + payload));
    assertThrows(IllegalArgumentException.class, () -> LogSortInformation
        .deserialize(sortId + "|accumulo.dfs|hdfs://nn/wal|hdfs://nn/dest"));
  }

  @Test
  void malformedPayload() {
    String id = UUID.randomUUID().toString();
    for (String payload : new String[] {id + "||c291cmNl|ZGVzdA", id + "|bad-id|c291cmNl|ZGVzdA",
        id + "|accumulo.dfs||ZGVzdA", id + "|accumulo.dfs|c291cmNl|IA"}) {
      assertThrows(IllegalArgumentException.class, () -> LogSortInformation.deserialize(payload));
    }
    assertThrows(IllegalArgumentException.class,
        () -> LogSortInformation.deserialize("source|dest"));
    assertThrows(IllegalArgumentException.class,
        () -> LogSortInformation.deserialize("not-a-uuid|source|dest"));
    assertThrows(IllegalArgumentException.class,
        () -> LogSortInformation.deserialize(UUID.randomUUID() + "|source|dest"));
    assertThrows(IllegalArgumentException.class,
        () -> LogSortInformation.deserialize(UUID.randomUUID() + "provider|source|dest|extra"));
  }
}
