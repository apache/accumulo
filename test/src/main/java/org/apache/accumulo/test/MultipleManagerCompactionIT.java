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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.SocketException;
import java.util.Locale;
import java.util.Map;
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
import org.apache.accumulo.core.lock.ServiceLockPaths;
import org.apache.accumulo.core.metrics.Metric;
import org.apache.accumulo.core.metrics.MetricsInfo;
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
    cfg.getClusterServerConfiguration().addCompactorResourceGroup(GROUP1, 0);
    cfg.getClusterServerConfiguration().addCompactorResourceGroup(GROUP2, 0);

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
      DoublePredicate valuePredicate) {
    if (!metric.getName().equals(metricName.getName())) {
      return false;
    }

    String queueTag = metric.getTags().get(MetricsInfo.QUEUE_TAG_KEY);
    if (queue == null ? queueTag != null : !queue.toLowerCase(Locale.ROOT).equals(queueTag)) {
      return false;
    }

    return valuePredicate.test(Double.parseDouble(metric.getValue()));
  }

  private void waitForMetric(Metric metricName, String queue, DoublePredicate valuePredicate)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);

    while (System.nanoTime() < deadline) {
      TestStatsDSink.Metric metric = queueMetrics.poll(100, TimeUnit.MILLISECONDS);
      if (metric != null && isMetric(metric, metricName, queue, valuePredicate)) {
        return;
      }
    }

    throw new AssertionError(
        "Timed out waiting for metric " + metricName.getName() + " with queue=" + queue);
  }

  private void waitForInitialQueueMetrics() throws InterruptedException {
    for (String queue : new String[] {GROUP1, GROUP2}) {
      waitForMetric(Metric.COMPACTOR_JOB_PRIORITY_QUEUES, null, v -> v > 0);
      waitForMetric(Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_QUEUED, queue, v -> v > 0);
      waitForMetric(Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_SIZE, queue, v -> v > 0);
      waitForMetric(Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_PRIORITY, queue, v -> true);
      waitForMetric(Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_MIN_AGE, queue, v -> v > 0);
      waitForMetric(Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_MAX_AGE, queue, v -> v > 0);
      waitForMetric(Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_AVG_AGE, queue, v -> v > 0);
    }
  }

  private void waitForDrainedQueues() throws InterruptedException {
    boolean queued1 = false;
    boolean size1 = false;
    boolean dequeued1 = false;
    boolean queued2 = false;
    boolean size2 = false;
    boolean dequeued2 = false;

    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
    while (System.nanoTime() < deadline) {
      TestStatsDSink.Metric metric = queueMetrics.poll(100, TimeUnit.MILLISECONDS);
      if (metric == null) {
        continue;
      }

      queued1 |=
          isMetric(metric, Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_QUEUED, GROUP1, v -> v == 0);
      size1 |= isMetric(metric, Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_SIZE, GROUP1, v -> v == 0);
      dequeued1 |=
          isMetric(metric, Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_DEQUEUED, GROUP1, v -> v > 0);
      queued2 |=
          isMetric(metric, Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_QUEUED, GROUP2, v -> v == 0);
      size2 |= isMetric(metric, Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_SIZE, GROUP2, v -> v == 0);
      dequeued2 |=
          isMetric(metric, Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_DEQUEUED, GROUP2, v -> v > 0);

      if (queued1 && size1 && dequeued1 && queued2 && size2 && dequeued2) {
        return;
      }
    }

    throw new AssertionError("Timed out waiting for drained queue metrics: " + "DCQ1 queued="
        + queued1 + " size=" + size1 + " dequeued=" + dequeued1 + "; DCQ2 queued=" + queued2
        + " size=" + size2 + " dequeued=" + dequeued2);
  }

  private void waitForNoCompactors() {
    Wait.waitFor(() -> getCluster().getServerContext().getServerPaths()
        .getCompactor(ServiceLockPaths.ResourceGroupPredicate.ANY,
            ServiceLockPaths.AddressSelector.all(), true)
        .isEmpty(), 60_000);
  }

  private void stopCompactors() throws Exception {
    getCluster().getClusterControl().stopAllServers(ServerType.COMPACTOR);
    waitForNoCompactors();
  }

  private void startCompactors() throws IOException {
    getCluster().getConfig().getClusterServerConfiguration().addCompactorResourceGroup(GROUP1, 1);
    getCluster().getConfig().getClusterServerConfiguration().addCompactorResourceGroup(GROUP2, 1);
    getCluster().getClusterControl().start(ServerType.COMPACTOR);
  }

  private void runQueuedCompactionPhase(AccumuloClient client, String table1, int table1Modulus,
      String table2, int table2Modulus) throws Exception {
    queueMetrics.clear();
    stopCompactors();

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

      waitForInitialQueueMetrics();

      queueMetrics.clear();
      startCompactors();
      waitForDrainedQueues();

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
      runQueuedCompactionPhase(client, table1, 6, table2, 15);

      Map<ResourceGroupId,HostAndPort> assignmentsBefore =
          getServerContext().getCoordinatorLocations().groupAssignments();
      HostAndPort dcq1Before = assignmentsBefore.get(ResourceGroupId.of(GROUP1));
      HostAndPort dcq2Before = assignmentsBefore.get(ResourceGroupId.of(GROUP2));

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
      HostAndPort dcq1After = assignmentsAfter.get(ResourceGroupId.of(GROUP1));
      HostAndPort dcq2After = assignmentsAfter.get(ResourceGroupId.of(GROUP2));
      assertTrue(!dcq1Before.equals(dcq1After) || !dcq2Before.equals(dcq2After),
          "Expected at least one resource group to be reassigned after manager failover");

      runQueuedCompactionPhase(client, table1, 30, table2, 30);
    } finally {
      if (metricTailer != null) {
        metricTailer.close();
      }
    }
  }
}
