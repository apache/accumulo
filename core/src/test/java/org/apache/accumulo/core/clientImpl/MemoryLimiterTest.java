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
package org.apache.accumulo.core.clientImpl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.apache.accumulo.core.util.UtilWaitThread;
import org.junit.jupiter.api.Test;

public class MemoryLimiterTest {
  @Test
  public void testBlocks() throws Exception {
    // Test ensures the memory limiter blocks operations when there is not enough memory.
    var memoryLimiter = new MemoryLimiter(1000);

    assertEquals(0, memoryLimiter.memoryUsed());

    ExecutorService executor = Executors.newCachedThreadPool();
    try {
      List<Future<Integer>> futures = new LinkedList<>();

      for (int i = 0; i < 50; i++) {
        final int memused = 90 + i;
        var future = executor.submit(() -> {
          memoryLimiter.useMemory(memused, () -> {});
          return memused;
        });
        futures.add(future);
      }

      while (!futures.isEmpty()) {
        var iter = futures.iterator();
        long memUsed = 0;
        while (iter.hasNext()) {
          var future = iter.next();
          if (future.isDone()) {
            memUsed += future.get();
            iter.remove();
          }
        }

        if (memUsed > 0) {
          assertTrue(memUsed <= 1000 + 50 + 90, "memUsed:" + memUsed);
          memoryLimiter.returnMemory(memUsed);
        } else {
          UtilWaitThread.sleep(1);
        }
      }

      assertEquals(0, memoryLimiter.memoryUsed());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testError() throws Exception {
    // Test ensures that when an error happens the memory limiter no longer functions
    var memoryLimiter = new MemoryLimiter(1000);

    assertThrows(IllegalStateException.class, () -> memoryLimiter.useMemory(5, () -> {
      throw new IllegalStateException();
    }));

    // subsequent operations should fail after an initial failure
    assertThrows(IllegalStateException.class, () -> memoryLimiter.useMemory(5, () -> {}));
  }

  @Test
  public void testNonPositive() {
    var memoryLimiter = new MemoryLimiter(1000);
    assertThrows(IllegalArgumentException.class, () -> memoryLimiter.useMemory(-5, () -> {}));
    assertThrows(IllegalArgumentException.class, () -> memoryLimiter.useMemory(0, () -> {}));
    assertThrows(IllegalArgumentException.class, () -> memoryLimiter.returnMemory(-5));
    assertThrows(IllegalArgumentException.class, () -> memoryLimiter.returnMemory(0));
    assertThrows(IllegalArgumentException.class, () -> new MemoryLimiter(-5));
    assertThrows(IllegalArgumentException.class, () -> new MemoryLimiter(0));
    assertEquals(0, memoryLimiter.memoryUsed());
  }

  @Test
  public void testReturnTooMuch() throws Exception {
    var memoryLimiter = new MemoryLimiter(1000);
    memoryLimiter.useMemory(10, () -> {});
    assertThrows(IllegalArgumentException.class, () -> memoryLimiter.returnMemory(50));
    assertEquals(10, memoryLimiter.memoryUsed());
  }

  @Test
  public void testMemUsed() throws Exception {
    var memoryLimiter = new MemoryLimiter(1000);
    memoryLimiter.useMemory(10, () -> {});
    assertEquals(10, memoryLimiter.memoryUsed());
    memoryLimiter.useMemory(11, () -> {});
    assertEquals(21, memoryLimiter.memoryUsed());
    memoryLimiter.useMemory(12, () -> {});
    assertEquals(33, memoryLimiter.memoryUsed());
    memoryLimiter.returnMemory(11);
    assertEquals(22, memoryLimiter.memoryUsed());
    memoryLimiter.returnMemory(10);
    assertEquals(12, memoryLimiter.memoryUsed());
    memoryLimiter.returnMemory(12);
    assertEquals(0, memoryLimiter.memoryUsed());
  }
}
