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
package org.apache.accumulo.core.fate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;

import org.junit.jupiter.api.Test;

public class FatePartitionTest {

  private static FateId id(FateInstanceType type, long msb, long lsb) {
    return FateId.from(type, new UUID(msb, lsb));
  }

  private static void assertSingle(FateInstanceType type, long msb, long lsb, long endMsb,
      long endLsb) {
    var fateId = id(type, msb, lsb);
    var partition = FatePartition.single(fateId);
    assertEquals(new FatePartition(fateId, id(type, endMsb, endLsb)), partition);
    assertTrue(partition.contains(fateId));
  }

  @Test
  public void testSingle() {
    for (var type : FateInstanceType.values()) {
      assertSingle(type, 0, 0, 0, 1);
      assertSingle(type, 1, Long.MAX_VALUE, 1, Long.MIN_VALUE);
      assertSingle(type, 1, -1, 2, 0);
      assertSingle(type, Long.MAX_VALUE, -1, Long.MIN_VALUE, 0);
      assertSingle(type, -1, -1, -1, -1);

      assertFalse(FatePartition.single(id(type, 1, 5)).contains(id(type, 1, 4)));
      assertFalse(FatePartition.single(id(type, 1, 5)).contains(id(type, 1, 6)));
      assertFalse(FatePartition.single(id(type, 1, -1)).contains(id(type, 2, 0)));
      assertFalse(FatePartition.single(id(type, -1, -1)).contains(id(type, -1, -2)));
      assertTrue(FatePartition.single(id(type, -1, -2)).contains(id(type, -1, -1)));
    }
  }
}
