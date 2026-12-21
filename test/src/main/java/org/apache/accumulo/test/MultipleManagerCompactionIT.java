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

import static org.apache.accumulo.test.compaction.ExternalCompactionTestUtils.GROUP1;
import static org.apache.accumulo.test.compaction.ExternalCompactionTestUtils.GROUP2;
import static org.apache.accumulo.test.compaction.ExternalCompactionTestUtils.MAX_DATA;
import static org.apache.accumulo.test.compaction.ExternalCompactionTestUtils.compact;
import static org.apache.accumulo.test.compaction.ExternalCompactionTestUtils.createTable;
import static org.apache.accumulo.test.compaction.ExternalCompactionTestUtils.getExpectedGroups;
import static org.apache.accumulo.test.compaction.ExternalCompactionTestUtils.row;
import static org.apache.accumulo.test.compaction.ExternalCompactionTestUtils.verify;
import static org.apache.accumulo.test.compaction.ExternalCompactionTestUtils.writeData;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.IOException;
import java.net.SocketException;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.DoublePredicate;

import org.apache.accumulo.core.client.Accumulo;
import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.conf.Property;
import org.apache.accumulo.core.data.ResourceGroupId;
import org.apache.accumulo.core.metrics.Metric;
import org.apache.accumulo.core.metrics.MetricsInfo;
import org.apache.accumulo.core.metrics.MetricsUtil;
import org.apache.accumulo.minicluster.ServerType;
import org.apache.accumulo.miniclusterImpl.MiniAccumuloConfigImpl;
import org.apache.accumulo.test.compaction.ExternalCompactionTestUtils;
import org.apache.accumulo.test.functional.ConfigurableMacBase;
import org.apache.accumulo.test.metrics.TestStatsDRegistryFactory;
import org.apache.accumulo.test.metrics.TestStatsDSink;
import org.apache.accumulo.test.util.Wait;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.google.common.net.HostAndPort;

public class MultipleManagerCompactionIT extends ConfigurableMacBase {

  private static TestStatsDSink sink;
  private final LinkedBlockingQueue<TestStatsDSink.Metric> queueMetrics =
      new LinkedBlockingQueue<>();
  private TestStatsDSink.Tailer metricTailer;

  @BeforeAll
  public static void before() throws SocketException {
    sink = new TestStatsDSink();
  }

  @AfterAll
  public static void after() {
    sink.close();
  }

  @Override
  public void configure(MiniAccumuloConfigImpl cfg, Configuration coreSite) {
    ExternalCompactionTestUtils.configureMiniCluster(cfg, coreSite);
    cfg.getClusterServerConfiguration().setNumManagers(3);

    cfg.setProperty(Property.GENERAL_MICROMETER_ENABLED, "true");
    cfg.setProperty(Property.GENERAL_MICROMETER_FACTORY, TestStatsDRegistryFactory.class.getName());
    cfg.setSystemProperties(Map.of(TestStatsDRegistryFactory.SERVER_HOST, "127.0.0.1",
        TestStatsDRegistryFactory.SERVER_PORT, Integer.toString(sink.getPort())));
    // This test could kill a manager after its written a compaction to the metadata table, but
    // before it returns it to the compactor via RPC which creates a dead compaction. Need to speed
    // up the dead compaction detection to handle this or else the test will hang.
    cfg.setProperty(Property.COMPACTION_COORDINATOR_DEAD_COMPACTOR_CHECK_INTERVAL, "2s");
    // Speed up time to detect a dead manager process by lowering ZK timeout
    cfg.setProperty(Property.INSTANCE_ZK_TIMEOUT, "10s");
    cfg.setProperty(Property.COMPACTION_COORDINATOR_ASSIGNMENT_MIN, "10ms");
    cfg.setProperty(Property.COMPACTION_COORDINATOR_ASSIGNMENT_MAX, "1s");
  }

  private boolean isMetric(TestStatsDSink.Metric metric, Metric metricName, String queue,
      HostAndPort manager, DoublePredicate valuePredicate) {
    if (!metric.getName().equals(metricName.getName())) {
      return false;
    }

    if (queue == null) {
      if (metric.getTags().get(MetricsInfo.QUEUE_TAG_KEY) != null) {
        return false;
      }
    } else {
      String queueTag = metric.getTags().get(MetricsInfo.QUEUE_TAG_KEY);
      if (queueTag == null || !queueTag.equals(queue.toLowerCase(Locale.ROOT))) {
        return false;
      }
    }

    if (manager != null) {
      String host = metric.getTags().get(MetricsInfo.HOST_TAG_KEY);
      String port = metric.getTags().get(MetricsInfo.PORT_TAG_KEY);
      if (host == null || !host.equals(MetricsUtil.formatString(manager.getHost())) || port == null
          || !port.equals(Integer.toString(manager.getPort()))) {
        return false;
      }
    }

    return valuePredicate.test(Double.parseDouble(metric.getValue()));
  }

  private void stopCompactorGroups() {
    for (String group : new String[] {GROUP1, GROUP2}) {
      getCluster().getConfig().getClusterServerConfiguration().addCompactorResourceGroup(group, 0);
      getCluster().getClusterControl().stopCompactorGroup(group);
    }
  }

  private void startCompactorGroups() throws IOException {
    for (String group : new String[] {GROUP1, GROUP2}) {
      getCluster().getConfig().getClusterServerConfiguration().addCompactorResourceGroup(group, 1);
    }
    getCluster().getClusterControl().start(ServerType.COMPACTOR);
  }

  private void recordQueueMetrics(TestStatsDSink.Metric metric, String queue, HostAndPort manager,
      EnumSet<Metric> required, EnumSet<Metric> observed, boolean drained) {
    for (Metric metricName : required) {
      DoublePredicate valuePredicate = switch (metricName) {
        case COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_QUEUED, COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_SIZE ->
          drained ? v -> v == 0 : v -> v > 0;
        case COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_DEQUEUED -> v -> v > 0;
        default -> v -> false;
      };

      if (isMetric(metric, metricName, queue, manager, valuePredicate)) {
        observed.add(metricName);
      }
    }
  }

  private void waitForQueueMetrics(HostAndPort dcq1Manager, HostAndPort dcq2Manager,
      boolean drained) {
    EnumSet<Metric> required = drained
        ? EnumSet.of(Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_QUEUED,
            Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_SIZE,
            Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_DEQUEUED)
        : EnumSet.of(Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_QUEUED,
            Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_SIZE);

    EnumSet<Metric> dcq1Observed = EnumSet.noneOf(Metric.class);
    EnumSet<Metric> dcq2Observed = EnumSet.noneOf(Metric.class);
    Set<HostAndPort> queueCountOwners = new HashSet<>();
    Set<HostAndPort> expectedOwners = new HashSet<>();
    expectedOwners.add(dcq1Manager);
    expectedOwners.add(dcq2Manager);

    Wait.waitFor(() -> {
      TestStatsDSink.Metric metric;
      while ((metric = queueMetrics.poll()) != null) {
        recordQueueMetrics(metric, GROUP1, dcq1Manager, required, dcq1Observed, drained);
        recordQueueMetrics(metric, GROUP2, dcq2Manager, required, dcq2Observed, drained);

        for (HostAndPort owner : expectedOwners) {
          if (isMetric(metric, Metric.COMPACTOR_JOB_PRIORITY_QUEUES, null, owner, v -> v > 0)) {
            queueCountOwners.add(owner);
          }
        }
      }

      return dcq1Observed.containsAll(required) && dcq2Observed.containsAll(required)
          && (drained || queueCountOwners.containsAll(expectedOwners));
    }, 120_000, Wait.SLEEP_MILLIS, drained ? "Timed out waiting for DCQ1/DCQ2 queues to drain"
        : "Timed out waiting for initial DCQ1/DCQ2 queue metrics");
  }

  private void runQueuedCompactionPhase(AccumuloClient client, String table1, int table1Modulus,
      String table2, int table2Modulus) throws Exception {
    queueMetrics.clear();
    stopCompactorGroups();

    var assignments = getServerContext().getCoordinatorLocations().groupAssignments();
    HostAndPort dcq1Manager = assignments.get(ResourceGroupId.of(GROUP1));
    HostAndPort dcq2Manager = assignments.get(ResourceGroupId.of(GROUP2));

    assertNotNull(dcq1Manager);
    assertNotNull(dcq2Manager);

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> table1Compaction = executor.submit(() -> {
        compact(client, table1, table1Modulus, GROUP1, true);
        return null;
      });
      Future<?> table2Compaction = executor.submit(() -> {
        compact(client, table2, table2Modulus, GROUP2, true);
        return null;
      });

      waitForQueueMetrics(dcq1Manager, dcq2Manager, false);

      queueMetrics.clear();
      startCompactorGroups();
      waitForQueueMetrics(dcq1Manager, dcq2Manager, true);

      table1Compaction.get(240, TimeUnit.SECONDS);
      table2Compaction.get(240, TimeUnit.SECONDS);

      verify(client, table1, table1Modulus);
      verify(client, table2, table2Modulus);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void test() throws Exception {
    metricTailer = sink.tail("accumulo.compaction.", queueMetrics::add);
    String[] names = this.getUniqueNames(2);
    try (AccumuloClient client =
        Accumulo.newClient().from(getCluster().getClientProperties()).build()) {

      // wait for two coordinator locations to show up in zookeeper, the primary manager will not be
      // assigned anything
      Wait.waitFor(
          () -> getServerContext().getCoordinatorLocations().sortedUniqueHost().size() == 2);
      assertEquals(getExpectedGroups(),
          getServerContext().getCoordinatorLocations().groupAssignments().keySet());

      String table1 = names[0];
      createTable(client, table1, "cs1");

      String table2 = names[1];
      createTable(client, table2, "cs2");

      writeData(client, table1);
      writeData(client, table2);
      SortedSet<Text> splits = new TreeSet<>();
      splits.add(new Text(row(MAX_DATA / 2)));
      client.tableOperations().addSplits(table2, splits);
      runQueuedCompactionPhase(client, table1, 2, table2, 3);
      getCluster().getConfig().getClusterServerConfiguration().setNumManagers(5);
      getCluster().getClusterControl().start(ServerType.MANAGER);

      // wait for four coordinator locations to show up in zookeeper, the primary manager will not
      // be assigned anything
      Wait.waitFor(
          () -> getServerContext().getCoordinatorLocations().sortedUniqueHost().size() == 4);
      assertEquals(getExpectedGroups(),
          getServerContext().getCoordinatorLocations().groupAssignments().keySet());
      compact(client, table1, 3, GROUP1, true);
      verify(client, table1, 6);

      compact(client, table2, 5, GROUP2, true);
      verify(client, table2, 15);

      runQueuedCompactionPhase(client, table1, 6, table2, 15);

      // kill three managers
      for (var proc : getCluster().getProcesses().get(ServerType.MANAGER).stream().limit(3)
          .toList()) {
        getCluster().getClusterControl().killProcess(ServerType.MANAGER, proc);
      }

      // wait for one coordinator location to show up in zookeeper
      Wait.waitFor(
          () -> getServerContext().getCoordinatorLocations().sortedUniqueHost().size() == 1,
          120_000);
      assertEquals(getExpectedGroups(),
          getServerContext().getCoordinatorLocations().groupAssignments().keySet());

      Map<ResourceGroupId,HostAndPort> assignmentsAfter =
          getServerContext().getCoordinatorLocations().groupAssignments();
      assertNotNull(assignmentsAfter.get(ResourceGroupId.of(GROUP1)));
      assertNotNull(assignmentsAfter.get(ResourceGroupId.of(GROUP2)));

      compact(client, table1, 5, GROUP1, true);
      verify(client, table1, 30);

      compact(client, table2, 2, GROUP2, true);
      verify(client, table2, 30);
      runQueuedCompactionPhase(client, table1, 30, table2, 30);
    } finally {
      if (metricTailer != null) {
        metricTailer.close();
      }
    }
  }
}
