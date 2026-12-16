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

import java.util.concurrent.atomic.AtomicReference;

import com.google.common.base.Preconditions;

public class MemoryLimiter {

  private final long memoryLimit;
  private long memoryUsed = 0;
  private final AtomicReference<RuntimeException> error = new AtomicReference<>(null);

  public MemoryLimiter(long memoryLimit) {
    Preconditions.checkArgument(memoryLimit > 0, "Illegal limit %s", memoryLimit);
    this.memoryLimit = memoryLimit;
  }

  /**
   * Blocks until the amount of memory needed is available.
   *
   *
   * @param amount positive amount of memory that will
   * @param operation an operation that will use the specified amount of memory
   */
  public void useMemory(long amount, Runnable operation) {
    Preconditions.checkArgument(amount > 0, "Illegal memory amount %s", amount);
    synchronized (this) {
      while (memoryUsed + amount > memoryLimit) {
        try {
          wait();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }

      memoryUsed += amount;
    }

    try {
      operation.run();
    } catch (RuntimeException e) {
      error.set(e);
      throw e;
    }

    if (error.get() != null) {
      throw new IllegalStateException(
          "A previous operation failed and the amount of memory used is unknown", error.get());
    }
  }

  /**
   * Decrements memory used and unblocks any operations waiting on memory.
   */
  public void returnMemory(long amount) {
    Preconditions.checkArgument(amount > 0, "Illegal memory amount %s", amount);
    synchronized (this) {
      Preconditions.checkArgument(memoryUsed >= amount, "memoryUsed:%s amount:%s", memoryUsed,
          amount);
      memoryUsed -= amount;
      notifyAll();
    }
  }

  public synchronized long memoryUsed() {
    return memoryUsed;
  }
}
