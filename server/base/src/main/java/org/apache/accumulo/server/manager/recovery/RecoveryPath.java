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
package org.apache.accumulo.server.manager.recovery;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.apache.accumulo.core.tabletserver.log.LogEntry;
import org.apache.hadoop.fs.Path;

import com.google.common.hash.Hashing;

public class RecoveryPath {

  /** Derive the recovery path using the WAL UUID and configured recovery directories. */
  public static Path getRecoveryPath(LogEntry logEntry, Collection<String> recoveryDirectories) {
    return getRecoveryPath(logEntry.getUniqueID(), recoveryDirectories);
  }

  public static Path getRecoveryPath(UUID walId, Collection<String> recoveryDirectories) {
    return new Path(chooseRecoveryVolume(walId, recoveryDirectories), walId.toString());
  }

  /**
   * Selects the recovery directory with the highest stable rendezvous hash score for this WAL.
   *
   * <p>
   * Sorting the normalized directory strings makes the choice independent of collection iteration
   * order. The UUID makes assignments appear random and distribute WALs across configured volumes.
   */
  public static Path chooseRecoveryVolume(UUID walId, Collection<String> recoveryDirectories) {
    Set<String> uniqueDirectories = new HashSet<>();
    for (String directory : recoveryDirectories) {
      uniqueDirectories.add(new Path(directory).toString());
    }
    if (uniqueDirectories.isEmpty()) {
      throw new IllegalArgumentException("No recovery directories are configured");
    }

    List<String> directories = new ArrayList<>(uniqueDirectories);
    directories.sort(Comparator.naturalOrder());

    // TODO: Replace rendezvous hashing with a configurable volume chooser for WAL sorting.
    String selectedDirectory = null;
    long selectedScore = 0;
    for (String directory : directories) {
      long score =
          Hashing.murmur3_128().hashString(walId.toString() + "\u0000" + directory, UTF_8).asLong();
      if (selectedDirectory == null || Long.compareUnsigned(score, selectedScore) > 0) {
        selectedDirectory = directory;
        selectedScore = score;
      }
    }
    return new Path(selectedDirectory);
  }

}
