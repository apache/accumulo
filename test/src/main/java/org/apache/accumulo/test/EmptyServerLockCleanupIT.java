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
package org.apache.accumulo.test;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;

import org.apache.accumulo.compactor.Compactor;
import org.apache.accumulo.coordinator.CompactionCoordinator;
import org.apache.accumulo.core.Constants;
import org.apache.accumulo.core.fate.zookeeper.ZooReaderWriter;
import org.apache.accumulo.core.spi.scan.ScanServerSelector;
import org.apache.accumulo.core.util.compaction.ExternalCompactionUtil;
import org.apache.accumulo.harness.MiniClusterConfigurationCallback;
import org.apache.accumulo.harness.SharedMiniClusterBase;
import org.apache.accumulo.minicluster.ServerType;
import org.apache.accumulo.miniclusterImpl.MiniAccumuloConfigImpl;
import org.apache.accumulo.server.ServerContext;
import org.apache.accumulo.test.util.Wait;
import org.apache.accumulo.tserver.ScanServer;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class EmptyServerLockCleanupIT extends SharedMiniClusterBase {
  private static final String COMPACTOR_QUEUE = "cleanup_test";
  private static final long STARTUP_TIMEOUT = Duration.ofMinutes(2).toMillis();
  private static final long CLEANUP_TIMEOUT = Duration.ofMinutes(6).toMillis();

  private static class EmptyServerLockCleanupITConfiguration
      implements MiniClusterConfigurationCallback {
    @Override
    public void configureMiniCluster(MiniAccumuloConfigImpl cfg, Configuration coreSite) {
      cfg.setNumScanServers(1);
      cfg.setNumCompactors(1);
    }
  }

  @BeforeAll
  public static void start() throws Exception {
    EmptyServerLockCleanupITConfiguration c = new EmptyServerLockCleanupITConfiguration();
    SharedMiniClusterBase.startMiniClusterWithConfig(c);
    getCluster().getClusterControl().startCoordinator(CompactionCoordinator.class);
  }

  @AfterAll
  public static void stop() throws Exception {
    SharedMiniClusterBase.stopMiniCluster();
  }

  @Override
  protected Duration defaultTimeout() {
    return Duration.ofMinutes(7);
  }

  @Test
  public void testEmptyServerLockNodesAreCleanedUp() throws Exception {
    ServerContext ctx = getCluster().getServerContext();
    ZooReaderWriter zrw = ctx.getZooReaderWriter();

    getCluster().getClusterControl().startScanServer(ScanServer.class, 1,
        ScanServerSelector.DEFAULT_SCAN_SERVER_GROUP_NAME);
    getCluster().getClusterControl().startCompactors(Compactor.class, 1, COMPACTOR_QUEUE);

    Wait.waitFor(
        () -> ctx.getScanServers().size() == 1 && ExternalCompactionUtil.getCompactorAddrs(ctx)
            .getOrDefault(COMPACTOR_QUEUE, List.of()).size() == 1,
        STARTUP_TIMEOUT, Wait.SLEEP_MILLIS, "Expected the scan server and compactor to register");

    String scanServerAddress = ctx.getScanServers().keySet().iterator().next();
    String compactorAddress =
        ExternalCompactionUtil.getCompactorAddrs(ctx).get(COMPACTOR_QUEUE).get(0).toString();

    String scanServerPath = ctx.getZooKeeperRoot() + Constants.ZSSERVERS + "/" + scanServerAddress;
    String compactorPath = ctx.getZooKeeperRoot() + Constants.ZCOMPACTORS + "/" + COMPACTOR_QUEUE
        + "/" + compactorAddress;

    assertTrue(zrw.exists(scanServerPath), "Expected scan-server registration node");
    assertTrue(zrw.exists(compactorPath), "Expected compactor registration node");

    getCluster().getClusterControl().stopAllServers(ServerType.SCAN_SERVER);
    getCluster().getClusterControl().stopAllServers(ServerType.COMPACTOR);

    Wait.waitFor(() -> !zrw.exists(scanServerPath) && !zrw.exists(compactorPath), CLEANUP_TIMEOUT,
        Wait.SLEEP_MILLIS, "Expected the stopped servers' registration nodes to be removed");
  }
}
