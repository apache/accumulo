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
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.apache.accumulo.core.tabletserver.log.LogEntry;
import org.apache.accumulo.server.log.DfsWalProvider;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;

import com.google.common.hash.Hashing;

class RecoveryPathTest {

  private static final String ID = "11111111-1111-1111-1111-111111111111";

  @Test
  void usesConfiguredRecoveryVolumeRegardlessOfWalLayout() {
    var dirs = List.of("hdfs://nn2/accumulo/recovery");
    for (String path : List.of("hdfs://nn1/accumulo/wal/" + ID,
        "hdfs://nn1/accumulo/wal/host+1234/" + ID)) {
      var log = LogEntry.fromReference(DfsWalProvider.PROVIDER_ID, path, UUID.fromString(ID));

      assertEquals(new Path(dirs.get(0), ID), RecoveryPath.getRecoveryPath(log, dirs));
    }
  }

  @Test
  void distributesOpaqueWalRecoveryAcrossVolumesDeterministically() {
    List<String> recoveryDirectories = List.of("hdfs://nn1/accumulo/recovery",
        "hdfs://nn2/accumulo/recovery", "hdfs://nn3/accumulo/recovery");
    Set<String> selectedVolumes = new HashSet<>();
    var placement = new RecoveryPath(recoveryDirectories);

    for (int i = 0; i < 300; i++) {
      UUID uuid = UUID.nameUUIDFromBytes(("wal-" + i).getBytes(UTF_8));
      String reference = "custom:wal?key=" + i;
      LogEntry logEntry = LogEntry.fromReference("custom", reference, uuid);
      Path selected = placement.getRecoveryPath(uuid);
      String previousWinner = null;
      long previousScore = 0;
      // These directories are in lexical order, as in the old implementation.
      for (String directory : recoveryDirectories) {
        long score = Hashing.murmur3_128().hashString(uuid.toString() + "\u0000" + directory, UTF_8)
            .asLong();
        if (previousWinner == null || Long.compareUnsigned(score, previousScore) > 0) {
          previousWinner = directory;
          previousScore = score;
        }
      }
      assertEquals(new Path(previousWinner, uuid.toString()), selected);
      Path selectedWithDifferentOrder = RecoveryPath.getRecoveryPath(logEntry, List
          .of(recoveryDirectories.get(2), recoveryDirectories.get(0), recoveryDirectories.get(1)));
      assertEquals(selected, selectedWithDifferentOrder);
      assertEquals(uuid.toString(), selected.getName());
      selectedVolumes.add(selected.getParent().toString());
    }

    assertEquals(recoveryDirectories.size(), selectedVolumes.size());
  }
}
