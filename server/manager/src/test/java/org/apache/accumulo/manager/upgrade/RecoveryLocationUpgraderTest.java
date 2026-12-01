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
package org.apache.accumulo.manager.upgrade;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.accumulo.core.conf.DefaultConfiguration;
import org.apache.accumulo.core.volume.VolumeImpl;
import org.apache.accumulo.server.fs.VolumeManager;
import org.apache.accumulo.server.fs.VolumeManagerImpl;
import org.apache.accumulo.server.log.DfsWalProvider;
import org.apache.accumulo.server.log.LogSortInformation;
import org.apache.accumulo.server.log.SortedLogState;
import org.apache.accumulo.server.manager.recovery.RecoveryPath;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RecoveryLocationUpgraderTest {
  @TempDir
  java.nio.file.Path tempDir;

  @Test
  void relocatesCompletedSortWithoutRawWalAndRetargetsQueuedWork() throws IOException {
    try (var fs = VolumeManagerImpl.getLocalForTesting(tempDir.toString())) {
      var id = UUID.randomUUID();
      Path oldVolume = new Path(tempDir.resolve("old").toUri());
      Path newVolume = new Path(tempDir.resolve("new").toUri());
      var recoveryDirs = Set.of(new Path(newVolume, "recovery").toString());
      Path source = new Path(oldVolume, "recovery/" + id);
      Path destination = RecoveryPath.getRecoveryPath(id, recoveryDirs);
      writeCompletedSort(fs, source, 42);

      var migration = new RecoveryLocationUpgrader(fs, recoveryDirs, Map.of(oldVolume, newVolume));
      migration.migrateCompletedSorts();
      migration.migrateCompletedSorts(); // Retry after the source has been moved.
      var work = new LogSortInformation(id, DfsWalProvider.PROVIDER_ID,
          new Path(oldVolume, "wal/host+1234/" + id).toString(), source.toString());
      var updated = migration.retarget(work);
      assertEquals(updated, migration.retarget(updated));
      assertEquals(destination.toString(), updated.destination());
      assertEquals(new Path(newVolume, "wal/host+1234/" + id).toString(), updated.source());
      assertTrue(fs.exists(SortedLogState.getFinishedMarkerPath(destination.toString())));
      assertFalse(fs.exists(source));
      try (var in = fs.open(new Path(destination, "part-r-00000.rf"))) {
        assertEquals(42, in.read());
      }
    }
  }

  @Test
  void reschedulesUnfinishedSortOnlyWhenRawWalIsReadable() throws IOException {
    try (var fs = VolumeManagerImpl.getLocalForTesting(tempDir.toString())) {
      var id = UUID.randomUUID();
      Path base = new Path(tempDir.toUri());
      Path oldSort = new Path(base, "old/recovery/" + id);
      Path raw = new Path(base, "old/wal/host+1234/" + id);
      Path newRecoveryDir = new Path(base, "new/recovery");
      fs.mkdirs(oldSort);
      var migration = new RecoveryLocationUpgrader(fs, Set.of(newRecoveryDir.toString()), Map.of());
      var work = new LogSortInformation(id, DfsWalProvider.PROVIDER_ID, raw.toString(),
          oldSort.toString());
      assertThrows(IOException.class, () -> migration.retarget(work));
      fs.create(raw).close();
      assertEquals(new Path(newRecoveryDir, id.toString()).toString(),
          migration.retarget(work).destination());
      assertTrue(fs.exists(oldSort));
    }
  }

  @Test
  void copiesAcrossFileSystemsAndRejectsConflictingCompletedOutput() throws IOException {
    var conf = new Configuration();
    Path oldVolume = new Path(tempDir.resolve("old").toUri());
    Path newVolume = new Path(tempDir.resolve("new").toUri());
    // Independent filesystem instances exercise the cross-filesystem copy path using local files.
    try (
        var oldFs = FileSystem
            .newInstanceLocal(conf);
        var fs = new VolumeManagerImpl(
            Map.of("",
                new VolumeImpl(FileSystem.newInstanceLocal(conf), newVolume.toUri().getPath())),
            DefaultConfiguration.getInstance(), conf) {
          @Override
          public FileSystem getFileSystemByPath(Path path) {
            return path.toUri().getPath().startsWith(oldVolume.toUri().getPath() + "/") ? oldFs
                : getVolumes().iterator().next().getFileSystem();
          }
        }) {
      var id = UUID.randomUUID();
      Path oldSort = new Path(oldVolume, "recovery/" + id);
      Path newSort = new Path(newVolume, "recovery/" + id);
      var migration = new RecoveryLocationUpgrader(fs, Set.of(newSort.getParent().toString()),
          Map.of(oldVolume, newVolume));
      writeCompletedSort(fs, oldSort, 42);
      writeCompletedSort(fs, newSort, 43);
      assertThrows(IOException.class, migration::migrateCompletedSorts);
      assertTrue(fs.exists(oldSort));
      fs.deleteRecursively(newSort);
      // Simulate an interrupted attempt with incomplete files in the staging directory.
      Path staging = new Path(newSort.getParent(), "." + id + ".upgrade");
      fs.mkdirs(staging);
      fs.create(new Path(staging, "partial")).close();
      migration.migrateCompletedSorts();
      assertFalse(fs.exists(oldSort));
      assertFalse(fs.exists(staging));
      try (var in = fs.open(new Path(newSort, "part-r-00000.rf"))) {
        assertEquals(42, in.read());
      }
    }
  }

  private static void writeCompletedSort(VolumeManager fs, Path path, int value)
      throws IOException {
    try (var out = fs.create(new Path(path, "part-r-00000.rf"))) {
      out.write(value);
    }
    fs.create(SortedLogState.getFinishedMarkerPath(path.toString())).close();
  }
}
