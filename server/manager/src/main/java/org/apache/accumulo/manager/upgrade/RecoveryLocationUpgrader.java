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

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.accumulo.server.fs.VolumeManager;
import org.apache.accumulo.server.fs.VolumeManager.FileType;
import org.apache.accumulo.server.fs.VolumeUtil;
import org.apache.accumulo.server.log.LogSortInformation;
import org.apache.accumulo.server.log.SortedLogState;
import org.apache.accumulo.server.manager.recovery.RecoveryPath;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.Path;

/** Migrates completed sorts before recovery workers begin using the new placement rule. */
class RecoveryLocationUpgrader {
  private final VolumeManager fs;
  private final Set<String> recoveryDirs;
  private final Map<Path,Path> replacements;

  RecoveryLocationUpgrader(VolumeManager fs, Set<String> recoveryDirs,
      Map<Path,Path> replacements) {
    this.fs = fs;
    this.recoveryDirs = recoveryDirs;
    this.replacements = replacements;
  }

  void migrateCompletedSorts() throws IOException {
    Set<Path> oldDirs = new HashSet<>();
    for (String dir : recoveryDirs) {
      oldDirs.add(new Path(dir));
    }
    for (var replacement : replacements.entrySet()) {
      oldDirs.add(new Path(replacement.getKey(), FileType.RECOVERY.getDirectory()));
      oldDirs.add(new Path(replacement.getValue(), FileType.RECOVERY.getDirectory()));
    }
    for (Path directory : oldDirs) {
      if (!fs.exists(directory)) {
        continue;
      }
      for (FileStatus status : fs.listStatus(directory)) {
        if (!status.isDirectory()) {
          continue;
        }
        Path source = status.getPath();
        UUID id;
        try {
          id = UUID.fromString(source.getName());
        } catch (IllegalArgumentException e) {
          continue;
        }
        if (id.toString().equals(source.getName())) {
          migrateSort(source, RecoveryPath.getRecoveryPath(id, recoveryDirs));
        }
      }
    }
  }

  LogSortInformation retarget(LogSortInformation work) throws IOException {
    Path destination = RecoveryPath.getRecoveryPath(work.sortId(), recoveryDirs);
    Path oldDestination = new Path(work.destination());
    migrateSort(oldDestination, destination);
    Path switchedDestination =
        VolumeUtil.switchVolume(oldDestination, FileType.RECOVERY, replacements);
    if (switchedDestination != null) {
      migrateSort(switchedDestination, destination);
    }
    Path source = effectiveWalPath(new Path(work.source()));
    ensureRecoverable(source, destination);
    return new LogSortInformation(work.sortId(), work.providerId(), source.toString(),
        destination.toString());
  }

  void ensureRecoverable(String reference, UUID id) throws IOException {
    ensureRecoverable(effectiveWalPath(new Path(reference)),
        RecoveryPath.getRecoveryPath(id, recoveryDirs));
  }

  private Path effectiveWalPath(Path source) {
    Path switched = VolumeUtil.switchVolume(source, FileType.WAL, replacements);
    return switched == null ? source : switched;
  }

  private void ensureRecoverable(Path source, Path destination) throws IOException {
    if (!finished(destination)) {
      // Opening the raw WAL is enough here; the sorter will validate its content.
      try (var ignored = fs.open(source)) {
        // No need to sort during upgrade.
      } catch (IOException e) {
        throw new IOException("Neither completed recovery output at " + destination
            + " nor a readable WAL at " + source, e);
      }
    }
  }

  private boolean finished(Path path) throws IOException {
    return fs.exists(SortedLogState.getFinishedMarkerPath(path.toString()));
  }

  private void migrateSort(Path source, Path destination) throws IOException {
    if (source.equals(destination) || !finished(source)) {
      return;
    }
    var sourceFs = fs.getFileSystemByPath(source);
    var destFs = fs.getFileSystemByPath(destination);
    if (finished(destination)) {
      // A replacement volume or a different URI may alias exactly the same directory.
      if (sourceFs.resolvePath(source).equals(destFs.resolvePath(destination))) {
        return;
      }
      if (!sameContents(source, destination)) {
        throw new IOException(
            "Conflicting completed WAL sorts at " + source + " and " + destination);
      }
      retireSource(source);
      return;
    }

    delete(destination); // Only unfinished output is safe to replace.
    if (!fs.mkdirs(destination.getParent()) && !fs.exists(destination.getParent())) {
      throw new IOException("Could not create recovery directory " + destination.getParent());
    }
    // HDFS rename is atomic within a namespace. Other filesystems may implement it as copy/delete.
    if (sourceFs == destFs && "hdfs".equals(sourceFs.getUri().getScheme())
        && fs.rename(source, destination)) {
      return;
    }

    // Leave the source intact until a verified copy has been published. A retry discards staging
    // left by an interrupted copy, or verifies both completed copies before deleting the source.
    Path staging = new Path(destination.getParent(), "." + destination.getName() + ".upgrade");
    delete(staging);
    if (!FileUtil.copy(sourceFs, source, destFs, staging, false, destFs.getConf())
        || !sameContents(source, staging)) {
      throw new IOException("Could not verify staged recovery output " + staging);
    }
    // Publish the completion marker last, even on filesystems without an atomic rename.
    delete(SortedLogState.getFinishedMarkerPath(staging.toString()));
    if (!fs.rename(staging, destination)) {
      throw new IOException("Could not publish recovery output " + destination);
    }
    fs.create(SortedLogState.getFinishedMarkerPath(destination.toString())).close();
    retireSource(source);
  }

  private void retireSource(Path source) throws IOException {
    // Remove the completion marker first so an interrupted delete is not mistaken for a
    // conflicting completed sort on retry.
    delete(SortedLogState.getFinishedMarkerPath(source.toString()));
    delete(source);
  }

  private void delete(Path path) throws IOException {
    if (fs.exists(path) && !fs.deleteRecursively(path) && fs.exists(path)) {
      throw new IOException("Could not remove recovery output " + path);
    }
  }

  private boolean sameContents(Path first, Path second) throws IOException {
    Map<String,FileStatus> files = new HashMap<>();
    for (FileStatus file : fs.listStatus(second)) {
      files.put(file.getPath().getName(), file);
    }
    byte[] firstBuffer = new byte[8192];
    byte[] secondBuffer = new byte[firstBuffer.length];
    for (FileStatus file : fs.listStatus(first)) {
      FileStatus other = files.remove(file.getPath().getName());
      if (other == null || !file.isFile() || !other.isFile() || file.getLen() != other.getLen()) {
        return false;
      }
      try (var in = fs.open(file.getPath()); var otherIn = fs.open(other.getPath())) {
        int n;
        while ((n = in.readNBytes(firstBuffer, 0, firstBuffer.length)) > 0) {
          if (otherIn.readNBytes(secondBuffer, 0, n) != n
              || !Arrays.equals(firstBuffer, 0, n, secondBuffer, 0, n)) {
            return false;
          }
        }
        if (otherIn.read() != -1) {
          return false;
        }
      }
    }
    return files.isEmpty();
  }
}
