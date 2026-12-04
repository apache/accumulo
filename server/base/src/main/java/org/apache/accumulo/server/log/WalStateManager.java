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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.accumulo.core.util.LazySingletons.GSON;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;

import org.apache.accumulo.core.fate.zookeeper.ZooReaderWriter;
import org.apache.accumulo.core.fate.zookeeper.ZooUtil.NodeExistsPolicy;
import org.apache.accumulo.core.fate.zookeeper.ZooUtil.NodeMissingPolicy;
import org.apache.accumulo.core.metadata.TServerInstance;
import org.apache.accumulo.core.tabletserver.log.LogEntry;
import org.apache.accumulo.server.ServerContext;
import org.apache.zookeeper.KeeperException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.gson.JsonParseException;

/**
 * This class governs the space in Zookeeper that advertises the status of Write-Ahead Logs in use
 * by tablet servers.
 *
 * <p>
 * The Accumulo Manager needs to know the state of the WALs to mark tablets during recovery. The GC
 * needs to know when a log is no longer needed so it can be removed.
 *
 * <p>
 * The state of the WALs is kept in Zookeeper under /accumulo/&lt;instanceid&gt;/wals. For each
 * server, there is a znode formatted like the TServerInstance.toString(): "host:port[sessionid]".
 * Under the server znode, is a node for each log, using the UUID for the log. In each of the WAL
 * znodes, a JSON object stores the current state of the log, provider ID, UUID, and reference.
 *
 * <p>
 * The state [OPEN, CLOSED, UNREFERENCED] is what the tablet server believes to be the state of the
 * file.
 *
 * <p>
 * In the event of a recovery, the log is identified as belonging to a dead server. The manager will
 * update the tablets assigned to that server with log references. Once all tablets have been
 * reassigned and the log references are removed, the log will be eligible for deletion.
 *
 */
public class WalStateManager {

  public static class WalMarkerException extends Exception {
    private static final long serialVersionUID = 1L;

    public WalMarkerException(Exception ex) {
      super(ex);
    }
  }

  private static final Logger log = LoggerFactory.getLogger(WalStateManager.class);

  public static final String ZWALS = "/wals";

  private record Marker(WalState state, String providerId, String uuid, String reference) {
  }

  public enum WalState {
    /* log is open, and may be written to */
    OPEN,
    /* log is closed, and will not be written to again */
    CLOSED,
    /* unreferenced: no tablet needs the log for recovery */
    UNREFERENCED
  }

  public record WalStatePath(WalState state, String providerId, String reference, UUID uniqueId) {
  }

  private final ZooReaderWriter zoo;

  private volatile boolean checkedExistance = false;

  public WalStateManager(ServerContext context) {
    this.zoo = context.getZooSession().asReaderWriter();
  }

  private String root() throws WalMarkerException {

    try {
      if (!checkedExistance && !zoo.exists(ZWALS)) {
        zoo.putPersistentData(ZWALS, new byte[0], NodeExistsPolicy.SKIP);
      }

      checkedExistance = true;
    } catch (KeeperException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new WalMarkerException(e);
    }

    return ZWALS;
  }

  // Tablet server exists
  public void initWalMarker(TServerInstance tsi) throws WalMarkerException {
    byte[] data = new byte[0];

    try {
      zoo.putPersistentData(root() + "/" + tsi, data, NodeExistsPolicy.FAIL);
    } catch (KeeperException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new WalMarkerException(e);
    }
  }

  public void addNewWalMarker(TServerInstance tsi, LogEntry entry) throws WalMarkerException {
    updateState(tsi, entry, WalState.OPEN);
  }

  private void updateState(TServerInstance tsi, LogEntry entry, WalState state)
      throws WalMarkerException {
    byte[] data = serialize(state, entry);
    try {
      NodeExistsPolicy policy = NodeExistsPolicy.OVERWRITE;
      if (state == WalState.OPEN) {
        policy = NodeExistsPolicy.FAIL;
      }
      log.debug("Setting {} to {}", entry.getUniqueID(), state);
      zoo.putPersistentData(root() + "/" + tsi + "/" + entry.getUniqueID(), data, policy);
    } catch (KeeperException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new WalMarkerException(e);
    }
  }

  public void walUnreferenced(TServerInstance tsi, LogEntry entry) throws WalMarkerException {
    updateState(tsi, entry, WalState.UNREFERENCED);
  }

  public void closeWal(TServerInstance tsi, LogEntry entry) throws WalMarkerException {
    try {
      zoo.overwritePersistentData(root() + "/" + tsi + "/" + entry.getUniqueID(),
          serialize(WalState.CLOSED, entry), -1);
    } catch (KeeperException.NoNodeException e) {
      // GC already removed the marker. Do not recreate it.
    } catch (KeeperException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new WalMarkerException(e);
    }
  }

  public static byte[] serialize(WalState state, LogEntry entry) {
    return GSON.get().toJson(new Marker(state, entry.getProviderId(),
        entry.getUniqueID().toString(), entry.getReference())).getBytes(UTF_8);
  }

  public static WalStatePath parse(byte[] data) {
    Marker marker;
    try {
      marker = GSON.get().fromJson(new String(data, UTF_8), Marker.class);
    } catch (JsonParseException e) {
      throw new IllegalArgumentException("Malformed WAL marker", e);
    }
    if (marker == null || marker.state() == null || marker.uuid() == null) {
      throw new IllegalArgumentException("Missing or invalid fields in WAL marker");
    }
    UUID uuid = UUID.fromString(marker.uuid());
    if (!uuid.toString().equals(marker.uuid())) {
      throw new IllegalArgumentException("Malformed WAL UUID in marker: " + marker.uuid());
    }
    LogEntry.validateReference(marker.providerId(), marker.reference());
    return new WalStatePath(marker.state(), marker.providerId(), marker.reference(), uuid);
  }

  public static WalStatePath parse(byte[] data, UUID expectedId) {
    WalStatePath result = parse(data);
    if (!expectedId.equals(result.uniqueId())) {
      throw new IllegalArgumentException(
          "WAL marker UUID " + result.uniqueId() + " does not match its znode name " + expectedId);
    }
    return result;
  }

  // Manager needs to know the logs for the given instance
  public List<LogEntry> getWalsInUse(TServerInstance tsi) throws WalMarkerException {
    List<LogEntry> result = new ArrayList<>();
    try {
      String zpath = root() + "/" + tsi;
      zoo.sync(zpath);
      for (String child : zoo.getChildren(zpath)) {
        byte[] zdata = null;
        try {
          // This function is called by the Manager. Its possible that Accumulo GC deletes an
          // unreferenced WAL in ZK after the call to getChildren above. Catch this exception inside
          // the loop so that not all children are ignored.
          zdata = zoo.getData(zpath + "/" + child);
        } catch (KeeperException.NoNodeException e) {
          log.debug("WAL state removed {} {} during getWalsInUse.  Likely a race condition between "
              + "manager and GC.", tsi, child);
        }

        if (zdata != null) {
          UUID walId = UUID.fromString(child);
          WalStatePath parts = parse(zdata, walId);
          if (parts.state() != WalState.UNREFERENCED) {
            result.add(LogEntry.fromReference(parts.providerId(), parts.reference(), walId));
          }
        }
      }
    } catch (KeeperException.NoNodeException e) {
      log.debug("{} has no wal entry in zookeeper, assuming no logs", tsi);
    } catch (KeeperException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new WalMarkerException(e);
    }
    return result;
  }

  // garbage collector wants the list of logs markers for all servers
  public Map<TServerInstance,List<UUID>> getAllMarkers() throws WalMarkerException {
    Map<TServerInstance,List<UUID>> result = new HashMap<>();
    try {
      String path = root();
      for (String child : zoo.getChildren(path)) {
        TServerInstance inst = new TServerInstance(child);
        List<UUID> logs = result.computeIfAbsent(inst, k -> new ArrayList<>());

        // This function is called by the Accumulo GC which deletes WAL markers. Therefore we do not
        // expect the following call to fail because the WAL info in ZK was deleted.
        for (String idString : zoo.getChildren(path + "/" + child)) {
          logs.add(UUID.fromString(idString));
        }
      }
    } catch (KeeperException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new WalMarkerException(e);
    }
    return result;
  }

  // garbage collector wants to know the state (open/closed) of a log, and the filename to delete
  public WalStatePath state(TServerInstance instance, UUID uuid) throws WalMarkerException {
    try {
      String path = root() + "/" + instance + "/" + uuid;
      return parse(zoo.getData(path), uuid);
    } catch (KeeperException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new WalMarkerException(e);
    }
  }

  /**
   * @return the state and path for all WAL markers.
   */
  public Set<WalStatePath> getAllState() throws WalMarkerException {
    Set<WalStatePath> result = new HashSet<>();
    forEachState(result::add);
    return result;
  }

  /** Visits existing markers without retaining all WAL IDs or states. */
  public void forEachState(Consumer<WalStatePath> consumer) throws WalMarkerException {
    try {
      String path = root();
      for (String server : zoo.getChildren(path)) {
        String serverPath = path + "/" + server;
        try {
          for (String child : zoo.getChildren(serverPath)) {
            try {
              consumer.accept(parse(zoo.getData(serverPath + "/" + child), UUID.fromString(child)));
            } catch (KeeperException.NoNodeException e) {
              // GC removed the marker after the children were listed.
            }
          }
        } catch (KeeperException.NoNodeException e) {
          // GC removed the server after the children were listed.
        }
      }
    } catch (KeeperException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new WalMarkerException(e);
    }
  }

  // garbage collector knows it's safe to remove the marker for a closed log
  public void removeWalMarker(TServerInstance instance, UUID uuid) throws WalMarkerException {
    try {
      log.debug("Removing {}", uuid);
      String path = root() + "/" + instance + "/" + uuid;
      zoo.delete(path);
    } catch (InterruptedException | KeeperException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new WalMarkerException(e);
    }
  }

  // garbage collector knows the instance is dead, and has no markers
  public void forget(TServerInstance instance) throws WalMarkerException {
    String path = root() + "/" + instance;
    try {
      zoo.recursiveDelete(path, NodeMissingPolicy.FAIL);
    } catch (InterruptedException | KeeperException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new WalMarkerException(e);
    }
  }

}
