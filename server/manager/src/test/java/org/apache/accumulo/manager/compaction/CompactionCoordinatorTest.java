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
package org.apache.accumulo.manager.compaction;

import static org.easymock.EasyMock.anyObject;
import static org.easymock.EasyMock.createMock;
import static org.easymock.EasyMock.eq;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.expectLastCall;
import static org.easymock.EasyMock.isA;
import static org.easymock.EasyMock.replay;
import static org.easymock.EasyMock.verify;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import org.apache.accumulo.core.client.admin.CompactionConfig;
import org.apache.accumulo.core.clientImpl.thrift.TInfo;
import org.apache.accumulo.core.clientImpl.thrift.ThriftSecurityException;
import org.apache.accumulo.core.compaction.thrift.TCompactionState;
import org.apache.accumulo.core.compaction.thrift.TDequeuedCompactionJob;
import org.apache.accumulo.core.compaction.thrift.TExternalCompaction;
import org.apache.accumulo.core.compaction.thrift.TNextCompactionJob;
import org.apache.accumulo.core.conf.DefaultConfiguration;
import org.apache.accumulo.core.conf.Property;
import org.apache.accumulo.core.data.ResourceGroupId;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.accumulo.core.dataImpl.thrift.TKeyExtent;
import org.apache.accumulo.core.fate.FateId;
import org.apache.accumulo.core.fate.FateInstanceType;
import org.apache.accumulo.core.iteratorsImpl.system.SystemIteratorUtil;
import org.apache.accumulo.core.manager.state.tables.TableState;
import org.apache.accumulo.core.metadata.ReferencedTabletFile;
import org.apache.accumulo.core.metadata.schema.Ample;
import org.apache.accumulo.core.metadata.schema.CompactionMetadata;
import org.apache.accumulo.core.metadata.schema.ExternalCompactionId;
import org.apache.accumulo.core.metadata.schema.TabletMetadata;
import org.apache.accumulo.core.metrics.MetricsInfo;
import org.apache.accumulo.core.securityImpl.thrift.TCredentials;
import org.apache.accumulo.core.spi.compaction.CompactionJob;
import org.apache.accumulo.core.spi.compaction.CompactionKind;
import org.apache.accumulo.core.tabletserver.thrift.TCompactionKind;
import org.apache.accumulo.core.tabletserver.thrift.TCompactionStats;
import org.apache.accumulo.core.tabletserver.thrift.TExternalCompactionJob;
import org.apache.accumulo.core.trace.TraceUtil;
import org.apache.accumulo.core.util.cache.Caches;
import org.apache.accumulo.core.util.compaction.CompactionJobImpl;
import org.apache.accumulo.core.util.time.SteadyTime;
import org.apache.accumulo.manager.Manager;
import org.apache.accumulo.manager.compaction.coordinator.CompactionCoordinator;
import org.apache.accumulo.manager.compaction.coordinator.CompactionReservationCheck;
import org.apache.accumulo.manager.compaction.queue.CompactionJobPriorityQueue;
import org.apache.accumulo.manager.compaction.queue.ResolvedCompactionJob;
import org.apache.accumulo.server.ServerContext;
import org.apache.accumulo.server.conf.TableConfiguration;
import org.apache.accumulo.server.fs.VolumeChooserEnvironmentImpl;
import org.apache.accumulo.server.fs.VolumeManager;
import org.apache.accumulo.server.security.AuditedSecurityOperation;
import org.apache.accumulo.server.tablets.UniqueNameAllocator;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.google.common.net.HostAndPort;

public class CompactionCoordinatorTest {

  private static final ResourceGroupId GROUP_ID = ResourceGroupId.of("R2DQ");

  public MetricsInfo getMockMetrics() {
    MetricsInfo metricsInfo = createMock(MetricsInfo.class);
    metricsInfo.addMetricsProducers(anyObject());
    expectLastCall().anyTimes();
    metricsInfo.init(List.of());
    expectLastCall().anyTimes();
    return metricsInfo;
  }

  public class TestCoordinator extends CompactionCoordinator {

    public TestCoordinator(Manager manager, List<TExternalCompaction> runningCompactions) {
      super(manager, t -> null);
    }

    @Override
    protected Set<HostAndPort> getCompactors(ResourceGroupId groupName) {
      return Set.of(HostAndPort.fromString("localhost:10000"),
          HostAndPort.fromString("localhost:10001"), HostAndPort.fromString("localhost:10002"));
    }

    @Override
    protected void startFailureSummaryLogging() {}

    @Override
    protected void startConfigMonitor(ScheduledThreadPoolExecutor schedExecutor) {}

    @Override
    protected void startWakeIdleCompactorThread(ScheduledThreadPoolExecutor schedExecutor) {}

    @Override
    public void compactionCompleted(TInfo tinfo, TCredentials credentials,
        String externalCompactionId, TKeyExtent textent, TCompactionStats stats, String groupName,
        String compactorAddress) throws ThriftSecurityException {}

    @Override
    public void compactionFailed(TInfo tinfo, TCredentials credentials, String externalCompactionId,
        TKeyExtent extent, String exceptionClassName, TCompactionState failureState,
        String groupName, String compactorAddress) throws ThriftSecurityException {}

    @Override
    protected CompactionMetadata reserveCompaction(ResolvedCompactionJob rcJob,
        String compactorAddress, ExternalCompactionId externalCompactionId) {
      return createExternalCompactionMetadata(rcJob, compactorAddress);
    }

    @Override
    protected CompactionMetadata createExternalCompactionMetadata(ResolvedCompactionJob job,
        String compactorAddress) {
      FateInstanceType type = FateInstanceType.fromTableId(job.getExtent().tableId());
      FateId fateId = FateId.from(type, UUID.randomUUID());
      return new CompactionMetadata(job.getJobFiles(),
          new ReferencedTabletFile(new Path("file:///accumulo/tables/1/default_tablet/F00001.rf")),
          compactorAddress, job.getKind(), job.getPriority(), job.getGroup(), true, fateId);
    }

    @Override
    protected TExternalCompactionJob createThriftJob(String externalCompactionId,
        CompactionMetadata ecm, ResolvedCompactionJob rcJob,
        Optional<CompactionConfig> compactionConfig) {
      return new TExternalCompactionJob(externalCompactionId, rcJob.getExtent().toThrift(),
          List.of(), SystemIteratorUtil.toIteratorConfig(List.of()),
          ecm.getOutputFile().getNormalizedPathStr(), ecm.getPropagateDeletes(),
          TCompactionKind.valueOf(ecm.getKind().name()),
          FateId.from(FateInstanceType.fromTableId(rcJob.getExtent().tableId()), UUID.randomUUID())
              .toThrift(),
          Map.of());
    }
  }

  private TableId tableId;
  private Manager manager;
  private ServerContext context;
  private AuditedSecurityOperation security;
  private MetricsInfo metricsInfo;
  private TableConfiguration tconf;
  private TCredentials rpcCreds;

  @BeforeEach
  public void setupMocks(TestInfo testInfo) throws Exception {
    rpcCreds = new TCredentials(null, null, null, null);

    tableId = TableId.of(testInfo.getDisplayName());

    metricsInfo = getMockMetrics();

    security = createMock(AuditedSecurityOperation.class);
    expect(security.canPerformSystemActions(rpcCreds)).andReturn(true).anyTimes();

    context = createMock(ServerContext.class);
    expect(context.getMetricsInfo()).andReturn(getMockMetrics()).anyTimes();
    expect(context.getSecurityOperation()).andReturn(security).anyTimes();
    expect(context.getScheduledExecutor()).andReturn(null).anyTimes();
    expect(context.getCaches()).andReturn(Caches.getInstance()).anyTimes();
    expect(context.getConfiguration()).andReturn(DefaultConfiguration.getInstance()).anyTimes();
    tconf = createMock(TableConfiguration.class);
    expect(tconf.get(Property.TABLE_COMPACTION_CONFIGURER))
        .andReturn(Property.TABLE_COMPACTION_CONFIGURER.getDefaultValue()).anyTimes();
    expect(context.getTableConfiguration(tableId)).andReturn(tconf).anyTimes();

    manager = createMock(Manager.class);
    expect(manager.getContext()).andReturn(context).anyTimes();
    expect(manager.getSteadyTime()).andReturn(SteadyTime.from(100000, TimeUnit.NANOSECONDS))
        .anyTimes();

    replay(manager, context, security, metricsInfo, tconf);
  }

  @AfterEach
  public void verifyMocks() {
    verify(manager, context, security, metricsInfo, tconf);
  }

  @Test
  public void testCoordinatorColdStart() throws Exception {
    var coordinator = new TestCoordinator(manager, new ArrayList<>());
    assertEquals(0, coordinator.getJobQueues().getQueuedJobCount());
    coordinator.shutdown();

    assertEquals(0, coordinator.getJobQueues().getQueuedJobCount());
  }

  @Test
  public void testGetCompactionJob() throws Exception {
    KeyExtent ke = new KeyExtent(tableId, new Text("z"), new Text("b"));

    TabletMetadata tm = createMock(TabletMetadata.class);
    expect(tm.getSelectedFiles()).andReturn(null).atLeastOnce();
    expect(tm.getExtent()).andReturn(ke).atLeastOnce();
    expect(tm.getFiles()).andReturn(Collections.emptySet()).atLeastOnce();
    expect(tm.getDirName()).andReturn("t-00001").atLeastOnce();
    replay(tm);

    var coordinator = new TestCoordinator(manager, new ArrayList<>());
    assertEquals(0, coordinator.getJobQueues().getQueuedJobCount());
    coordinator.shutdown();

    assertEquals(0, coordinator.getJobQueues().getQueuedJobCount());

    // Add a job to the job queue
    coordinator.getJobQueues().setAllowedGroups(Set.of(GROUP_ID));
    CompactionJob job1 =
        new CompactionJobImpl((short) 1, GROUP_ID, Set.of(), CompactionKind.SYSTEM);
    CompactionJob job2 =
        new CompactionJobImpl((short) 2, GROUP_ID, Set.of(), CompactionKind.SYSTEM);
    // should add two jobs to the queue
    coordinator.addJobs(new TInfo(), rpcCreds,
        List.of(new ResolvedCompactionJob(job1, tm).toThrift(),
            new ResolvedCompactionJob(job2, tm).toThrift()));
    CompactionJobPriorityQueue queue = coordinator.getJobQueues().getQueue(GROUP_ID);
    assertEquals(2, queue.getQueuedJobs());

    // Get the next job
    ExternalCompactionId eci = ExternalCompactionId.generate(UUID.randomUUID());
    TDequeuedCompactionJob unreservedJob =
        coordinator.getCompactionJob(new TInfo(), rpcCreds, GROUP_ID.toString());
    assertEquals(3, unreservedJob.getCompactorCount());
    assertNotNull(unreservedJob.getJob());
    TNextCompactionJob reservedJob = coordinator.reserveCompactionJob(new TInfo(), rpcCreds,
        unreservedJob.getJob(), "localhost:10241", eci.toString());
    TExternalCompactionJob createdJob = reservedJob.getJob();
    assertEquals(eci.toString(), createdJob.getExternalCompactionId());
    assertEquals(ke, KeyExtent.fromThrift(createdJob.getExtent()));

    assertEquals(1, coordinator.getJobQueues().getQueuedJobCount());

    verify(tm);
  }

  @Test
  public void testGetCompactionJobNoJobs() throws Exception {
    var coordinator = new TestCoordinator(manager, new ArrayList<>());
    TDequeuedCompactionJob unreservedJob =
        coordinator.getCompactionJob(TraceUtil.traceInfo(), rpcCreds, GROUP_ID.toString());
    assertEquals(3, unreservedJob.getCompactorCount());
    assertNull(unreservedJob.getJob());
  }

  private static class ReservationTestCoordinator extends CompactionCoordinator {

    ReservationTestCoordinator(Manager manager) {
      super(manager, t -> null);
    }

    CompactionMetadata callReserveCompaction(ResolvedCompactionJob rcJob, String compactorAddress,
        ExternalCompactionId externalCompactionId) {
      return reserveCompaction(rcJob, compactorAddress, externalCompactionId);
    }
  }

  private ResolvedCompactionJob createResolvedJob(KeyExtent extent, String dirName) {
    TabletMetadata tm = createMock(TabletMetadata.class);
    expect(tm.getSelectedFiles()).andReturn(null).atLeastOnce();
    expect(tm.getExtent()).andReturn(extent).atLeastOnce();
    expect(tm.getFiles()).andReturn(Collections.emptySet()).atLeastOnce();
    expect(tm.getDirName()).andReturn(dirName).atLeastOnce();
    replay(tm);
    CompactionJob job = new CompactionJobImpl((short) 1, GROUP_ID, Set.of(), CompactionKind.SYSTEM);
    ResolvedCompactionJob rcJob = new ResolvedCompactionJob(job, tm);
    verify(tm);
    return rcJob;
  }

  private class ReservationTestHarness implements AutoCloseable {
    private static final String BASE_URI = "hdfs://localhost:8000/accumulo";
    private static final String DIR_NAME = "t-00001";

    private final TableId tid = TableId.of("1");
    private final KeyExtent extent = new KeyExtent(tid, new Text("z"), new Text("b"));
    private final Path expectedDir = new Path(BASE_URI + "/tables/" + tid + "/" + DIR_NAME);
    private final Ample ample = createMock(Ample.class);
    private final VolumeManager vm = createMock(VolumeManager.class);
    private final UniqueNameAllocator allocator = createMock(UniqueNameAllocator.class);
    private final TableConfiguration tableConf = createMock(TableConfiguration.class);
    private final ServerContext localCtx = createMock(ServerContext.class);
    private final Manager localManager = createMock(Manager.class);
    private final List<Object> mocks =
        new ArrayList<>(List.of(ample, vm, allocator, tableConf, localCtx, localManager));
    private int fileCounter = 0;
    private ReservationTestCoordinator coordinator;

    ReservationTestHarness() {
      expect(tableConf.getTimeInMillis(Property.TABLE_COMPACTION_SELECTION_EXPIRATION))
          .andReturn(60000L).anyTimes();
      expect(tableConf.get(Property.TABLE_FILE_TYPE)).andReturn("rf").anyTimes();
      expect(localCtx.getSecurityOperation()).andReturn(security).anyTimes();
      expect(localCtx.getCaches()).andReturn(Caches.getInstance()).anyTimes();
      expect(localCtx.getConfiguration()).andReturn(DefaultConfiguration.getInstance()).anyTimes();
      expect(localCtx.getTableState(tid)).andReturn(TableState.ONLINE).anyTimes();
      expect(localCtx.getTableConfiguration(tid)).andReturn(tableConf).anyTimes();
      expect(localCtx.getAmple()).andReturn(ample).anyTimes();
      expect(localCtx.getVolumeManager()).andReturn(vm).anyTimes();
      expect(localCtx.getBaseUris()).andReturn(Set.of(BASE_URI)).anyTimes();
      expect(localCtx.getUniqueNameAllocator()).andReturn(allocator).anyTimes();
      expect(localManager.getContext()).andReturn(localCtx).anyTimes();
      expect(localManager.getSteadyTime()).andReturn(SteadyTime.from(100000, TimeUnit.NANOSECONDS))
          .anyTimes();
    }

    void expectAttempt(ExternalCompactionId ecid, Ample.ConditionalResult.Status status,
        Runnable onProcess) {
      Ample.ConditionalTabletsMutator tabletsMutator =
          createMock(Ample.ConditionalTabletsMutator.class);
      Ample.OperationRequirements operationRequirements =
          createMock(Ample.OperationRequirements.class);
      Ample.ConditionalTabletMutator tabletMutator =
          createMock(Ample.ConditionalTabletMutator.class);
      Ample.ConditionalResult conditionalResult = createMock(Ample.ConditionalResult.class);

      expect(vm.choose(isA(VolumeChooserEnvironmentImpl.class), eq(Set.of(BASE_URI))))
          .andReturn(BASE_URI).once();
      expect(allocator.getNextName()).andReturn(String.format("%07d", ++fileCounter)).once();
      expect(ample.conditionallyMutateTablets()).andReturn(tabletsMutator).once();
      expect(tabletsMutator.mutateTablet(extent)).andReturn(operationRequirements).once();
      expect(operationRequirements.requireAbsentOperation()).andReturn(tabletMutator).once();
      expect(tabletMutator.requireCheckSuccess(anyObject(CompactionReservationCheck.class)))
          .andReturn(tabletMutator).once();
      expect(tabletMutator.putExternalCompaction(eq(ecid), anyObject(CompactionMetadata.class)))
          .andReturn(tabletMutator).once();
      tabletMutator.submit(anyObject(Ample.RejectionHandler.class), anyObject());
      expectLastCall().once();
      expect(tabletsMutator.process()).andAnswer(() -> {
        if (onProcess != null) {
          onProcess.run();
        }
        return Map.of(extent, conditionalResult);
      }).once();
      expect(conditionalResult.getStatus()).andReturn(status).once();
      tabletsMutator.close();
      expectLastCall().once();

      mocks
          .addAll(List.of(tabletsMutator, operationRequirements, tabletMutator, conditionalResult));
    }

    CompactionMetadata reserve(String compactorAddress, ExternalCompactionId ecid) {
      if (coordinator == null) {
        replay(mocks.toArray());
        coordinator = new ReservationTestCoordinator(localManager);
      }
      return coordinator.callReserveCompaction(createResolvedJob(extent, DIR_NAME),
          compactorAddress, ecid);
    }

    void verifyAll() {
      verify(mocks.toArray());
    }

    @Override
    public void close() {
      if (coordinator != null) {
        coordinator.shutdown();
      }
    }
  }

  @Test
  public void testReserveCompactionRejectedDoesNotCreateDir() {
    ExternalCompactionId ecid = ExternalCompactionId.generate(UUID.randomUUID());
    try (var harness = new ReservationTestHarness()) {
      harness.expectAttempt(ecid, Ample.ConditionalResult.Status.REJECTED, null);
      assertNull(harness.reserve("localhost:10241", ecid));
      harness.verifyAll();
    }
  }

  @Test
  public void testReserveCompactionAcceptedCreatesDirAfterReservation() throws Exception {
    List<String> events = new ArrayList<>();
    ExternalCompactionId ecid1 = ExternalCompactionId.generate(UUID.randomUUID());
    ExternalCompactionId ecid2 = ExternalCompactionId.generate(UUID.randomUUID());

    try (var harness = new ReservationTestHarness()) {
      expect(harness.vm.listStatus(harness.expectedDir)).andAnswer(() -> {
        events.add("listStatus");
        throw new FileNotFoundException("missing dir");
      }).once();
      expect(harness.vm.mkdirs(harness.expectedDir)).andAnswer(() -> {
        events.add("mkdirs");
        return true;
      }).once();
      harness.expectAttempt(ecid1, Ample.ConditionalResult.Status.ACCEPTED,
          () -> events.add("process"));
      harness.expectAttempt(ecid2, Ample.ConditionalResult.Status.ACCEPTED,
          () -> events.add("process"));

      CompactionMetadata first = harness.reserve("localhost:10241", ecid1);
      assertNotNull(first);
      assertEquals(harness.expectedDir, first.getOutputFile().getPath().getParent());
      assertEquals(List.of("process", "listStatus", "mkdirs"), events);

      CompactionMetadata second = harness.reserve("localhost:10241", ecid2);
      assertNotNull(second);
      assertEquals(harness.expectedDir, second.getOutputFile().getPath().getParent());
      assertEquals(List.of("process", "listStatus", "mkdirs", "process"), events);
      harness.verifyAll();
    }
  }

  @Test
  public void testReserveCompactionDirCreationFailureAfterAccepted() throws Exception {
    String compactorAddress = "localhost:10241";
    ExternalCompactionId ecid1 = ExternalCompactionId.generate(UUID.randomUUID());
    ExternalCompactionId ecid2 = ExternalCompactionId.generate(UUID.randomUUID());

    try (var harness = new ReservationTestHarness()) {
      expect(harness.vm.listStatus(harness.expectedDir))
          .andThrow(new FileNotFoundException("missing dir")).times(2);
      expect(harness.vm.mkdirs(harness.expectedDir)).andThrow(new IOException("mkdir failed"))
          .once();
      expect(harness.vm.mkdirs(harness.expectedDir)).andReturn(true).once();
      harness.expectAttempt(ecid1, Ample.ConditionalResult.Status.ACCEPTED, null);
      harness.expectAttempt(ecid2, Ample.ConditionalResult.Status.ACCEPTED, null);

      CompletionException thrown =
          assertThrows(CompletionException.class, () -> harness.reserve(compactorAddress, ecid1));
      UncheckedIOException unchecked =
          assertInstanceOf(UncheckedIOException.class, thrown.getCause());
      assertEquals("mkdir failed", unchecked.getCause().getMessage());

      CompactionMetadata retry = harness.reserve(compactorAddress, ecid2);
      assertNotNull(retry);
      assertEquals(harness.expectedDir, retry.getOutputFile().getPath().getParent());
      harness.verifyAll();
    }
  }
}
