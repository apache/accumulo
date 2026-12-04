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

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.UUID;

import org.apache.accumulo.core.tabletserver.log.LogEntry;
import org.apache.hadoop.fs.Path;

import com.google.common.hash.Hashing;

public final class RecoveryPath {

  private record Directory(Path path, String name, byte[] encoded) {
    Directory(Path path, String name) {
      this(path, name, name.getBytes(UTF_8));
    }
  }

  private final Directory[] directories;

  public RecoveryPath(Collection<String> recoveryDirectories) {
    var normalized = new LinkedHashMap<String,Directory>();
    for (String directory : recoveryDirectories) {
      Path path = new Path(directory);
      String name = path.toString();
      normalized.computeIfAbsent(name, key -> new Directory(path, key));
    }
    if (normalized.isEmpty()) {
      throw new IllegalArgumentException("No recovery directories are configured");
    }
    directories = normalized.values().toArray(Directory[]::new);
  }

  /** Derive the recovery path using the WAL UUID and configured recovery directories. */
  public static Path getRecoveryPath(LogEntry logEntry, Collection<String> recoveryDirectories) {
    return getRecoveryPath(logEntry.getUniqueID(), recoveryDirectories);
  }

  public static Path getRecoveryPath(UUID walId, Collection<String> recoveryDirectories) {
    return new RecoveryPath(recoveryDirectories).getRecoveryPath(walId);
  }

  public Path getRecoveryPath(UUID walId) {
    String id = walId.toString();
    return new Path(chooseRecoveryVolume(id), id);
  }

  /**
   * Selects the recovery directory with the highest stable rendezvous hash score for this WAL.
   *
   * <p>
   * Lexical tie-breaking preserves the original sorted iteration's choice without sorting.
   */
  public static Path chooseRecoveryVolume(UUID walId, Collection<String> recoveryDirectories) {
    return new RecoveryPath(recoveryDirectories).chooseRecoveryVolume(walId.toString());
  }

  private Path chooseRecoveryVolume(String id) {
    if (directories.length == 1) {
      return directories[0].path();
    }
    byte[] idBytes = id.getBytes(UTF_8);
    Directory selectedDirectory = null;
    long selectedScore = 0;
    for (Directory directory : directories) {
      long score = Hashing.murmur3_128().newHasher(idBytes.length + 1 + directory.encoded().length)
          .putBytes(idBytes).putByte((byte) 0).putBytes(directory.encoded()).hash().asLong();
      if (selectedDirectory == null || Long.compareUnsigned(score, selectedScore) > 0
          || (score == selectedScore && directory.name().compareTo(selectedDirectory.name()) < 0)) {
        selectedDirectory = directory;
        selectedScore = score;
      }
    }
    return selectedDirectory.path();
  }

}
