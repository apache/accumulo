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
package org.apache.accumulo.core.logging;

import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.StorageStatistics;
import org.apache.hadoop.fs.StorageStatistics.LongStatistic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FileOperationsLogger {

  private static final Logger LOG = LoggerFactory.getLogger(Logging.PREFIX + "file_ops");

  private static final AtomicBoolean TASK_SUBMITTED = new AtomicBoolean(false);

  public static boolean isEnabled() {
    return LOG.isTraceEnabled();
  }

  public static void seekCalled(String file, long position, long nanos) {
    if (!isEnabled()) {
      return;
    }
    LOG.trace("BCFile: {} seek to position {}, took {} ns", file, position, nanos);
  }

  public static void readCalled(String file, int numBytes, long nanos) {
    if (!isEnabled()) {
      return;
    }
    LOG.trace("BCFile: {} read {} bytes, took {} ns", file, numBytes, nanos);
  }

  public static synchronized void startLoggingFileSystemMetrics(ScheduledExecutorService ex) {
    if (TASK_SUBMITTED.compareAndSet(false, true)) {
      @SuppressWarnings("unused")
      var unused = ex.scheduleWithFixedDelay(() -> {
        logFilesystemMetrics();
      }, 5, 5, TimeUnit.SECONDS);
    }
  }

  private static void logFilesystemMetrics() {
    if (!isEnabled()) {
      return;
    }
    StorageStatistics stats = FileSystem.getGlobalStorageStatistics().get("DFSOpsCountStatistics");
    if (stats != null) {
      Map<String,Long> dfsStats = new TreeMap<>();
      Iterator<LongStatistic> ops = stats.getLongStatistics();
      while (ops.hasNext()) {
        LongStatistic op = ops.next();
        Long value = op.getValue();
        if (value > 0) {
          dfsStats.put(op.getName(), value);
        }
      }
      if (!dfsStats.isEmpty()) {
        LOG.trace("Global DFS Metrics: {}", dfsStats);
      }
    }
  }
}
