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
package org.apache.accumulo.monitor.next;

import static com.google.common.base.Suppliers.memoize;
import static org.apache.accumulo.core.metrics.MetricsInfo.QUEUE_TAG_KEY;
import static org.apache.accumulo.monitor.next.SystemInformation.AlertCategory.Configuration;
import static org.apache.accumulo.monitor.next.SystemInformation.AlertCategory.Monitor;
import static org.apache.accumulo.monitor.next.SystemInformation.AlertCategory.Resource;
import static org.apache.accumulo.monitor.next.SystemInformation.AlertCategory.Table;
import static org.apache.accumulo.monitor.next.SystemInformation.AlertPriority.Critical;
import static org.apache.accumulo.monitor.next.SystemInformation.AlertPriority.High;
import static org.apache.accumulo.monitor.next.SystemInformation.AlertPriority.Info;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.apache.accumulo.core.Constants;
import org.apache.accumulo.core.client.AccumuloException;
import org.apache.accumulo.core.client.AccumuloSecurityException;
import org.apache.accumulo.core.client.TableNotFoundException;
import org.apache.accumulo.core.client.admin.TabletAvailability;
import org.apache.accumulo.core.client.admin.TabletInformation;
import org.apache.accumulo.core.client.admin.TabletMergeabilityInfo;
import org.apache.accumulo.core.client.admin.servers.ServerId;
import org.apache.accumulo.core.compaction.thrift.TExternalCompaction;
import org.apache.accumulo.core.conf.Property;
import org.apache.accumulo.core.data.ResourceGroupId;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.data.TabletId;
import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.accumulo.core.dataImpl.TabletIdImpl;
import org.apache.accumulo.core.fate.AdminUtil.TransactionStatus;
import org.apache.accumulo.core.fate.Fate.FateOperation;
import org.apache.accumulo.core.fate.FateInstanceType;
import org.apache.accumulo.core.fate.ReadOnlyFateStore.TStatus;
import org.apache.accumulo.core.lock.ServiceLockPaths.AddressSelector;
import org.apache.accumulo.core.lock.ServiceLockPaths.ResourceGroupPredicate;
import org.apache.accumulo.core.lock.ServiceLockPaths.ServiceLockPath;
import org.apache.accumulo.core.metadata.SystemTables;
import org.apache.accumulo.core.metadata.TabletState;
import org.apache.accumulo.core.metadata.schema.TabletMetadata.LocationType;
import org.apache.accumulo.core.metrics.Metric;
import org.apache.accumulo.core.metrics.MetricsUtil;
import org.apache.accumulo.core.metrics.flatbuffers.FMetric;
import org.apache.accumulo.core.metrics.flatbuffers.FTag;
import org.apache.accumulo.core.process.thrift.MetricResponse;
import org.apache.accumulo.core.process.thrift.MetricSource;
import org.apache.accumulo.core.spi.balancer.TableLoadBalancer;
import org.apache.accumulo.core.spi.compaction.CompactionServiceId;
import org.apache.accumulo.core.tabletscan.thrift.ActiveScan;
import org.apache.accumulo.core.util.compaction.RunningCompactionInfo;
import org.apache.accumulo.monitor.next.InformationFetcher.MetricFetcher;
import org.apache.accumulo.monitor.next.InformationFetcher.TableInformationFetcher;
import org.apache.accumulo.monitor.next.InformationFetcher.UpdateTaskFuture;
import org.apache.accumulo.monitor.next.deployment.DeploymentOverview;
import org.apache.accumulo.monitor.next.views.ColumnFactory;
import org.apache.accumulo.monitor.next.views.Status;
import org.apache.accumulo.monitor.next.views.TableData;
import org.apache.accumulo.monitor.next.views.TableData.Column;
import org.apache.accumulo.monitor.next.views.TableDataFactory;
import org.apache.accumulo.server.ServerContext;
import org.apache.accumulo.server.conf.TableConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.benmanes.caffeine.cache.Cache;
import com.google.common.net.HostAndPort;

public class SystemInformation {

  public static class InstanceOverview {
    private final AtomicLong numKVs = new AtomicLong(0);
    private final AtomicLong numFiles = new AtomicLong(0);
    private final AtomicLong numTables = new AtomicLong(0);
    private final AtomicLong numNamespaces = new AtomicLong(0);
    private final AtomicLong numTablets = new AtomicLong(0);
    private final AtomicLong totalFileSize = new AtomicLong(0);
    private final AtomicLong tabletsAssignedToDeadTServers = new AtomicLong(0);
    private final AtomicLong totalSuspendedTablets = new AtomicLong(0);
    private final AtomicLong tabletsNeedingRecovery = new AtomicLong(0);
    private final AtomicLong compactionsQueued = new AtomicLong(0);
    private final AtomicLong compactionsDequeued = new AtomicLong(0);
    private final AtomicLong compactionsRunning = new AtomicLong(0);
    private final AtomicLong compactionsFailed = new AtomicLong(0);
    private final AtomicLong scansTotalInProgress = new AtomicLong(0);
    private final AtomicLong scanTotalOpenFiles = new AtomicLong(0);
    private final AtomicLong scansTotalKvScanned = new AtomicLong(0);
    private final AtomicLong scansTotalKvReturned = new AtomicLong(0);
    private final AtomicLong scansTotalKvReturnedBytes = new AtomicLong(0);
    private final AtomicLong ingestTotalEntries = new AtomicLong(0);
    private final AtomicLong ingestTotalEntriesBytes = new AtomicLong(0);
    private final AtomicLong ingestNumTServersHolding = new AtomicLong(0);
    private final AtomicLong ingestTotalEntriesInMem = new AtomicLong(0);
    private final AtomicLong ingestBulkImportQueued = new AtomicLong(0);
    private final AtomicLong ingestBulkImportRunning = new AtomicLong(0);
    private final AtomicLong totalMinCQueued = new AtomicLong(0);
    private final AtomicLong totalMinCRunning = new AtomicLong(0);
    private final AtomicLong totalMinCCompleted = new AtomicLong(0);
    private final AtomicLong totalFateSubmitted = new AtomicLong(0);
    private final AtomicLong totalFateRunning = new AtomicLong(0);
    private final AtomicLong totalServersLowMem = new AtomicLong(0);

    public AtomicLong getNumKVs() {
      return numKVs;
    }

    public AtomicLong getNumFiles() {
      return numFiles;
    }

    public AtomicLong getNumTablets() {
      return numTablets;
    }

    public AtomicLong getNumTables() {
      return numTables;
    }

    public AtomicLong getNumNamespaces() {
      return numNamespaces;
    }

    public AtomicLong getTotalFileSize() {
      return totalFileSize;
    }

    public AtomicLong getTabletsAssignedToDeadTServers() {
      return tabletsAssignedToDeadTServers;
    }

    public AtomicLong getTotalSuspendedTablets() {
      return totalSuspendedTablets;
    }

    public AtomicLong getTabletsNeedingRecovery() {
      return tabletsNeedingRecovery;
    }

    public AtomicLong getCompactionsQueued() {
      return compactionsQueued;
    }

    public AtomicLong getCompactionsDequeued() {
      return compactionsDequeued;
    }

    public AtomicLong getCompactionsRunning() {
      return compactionsRunning;
    }

    public AtomicLong getCompactionsFailed() {
      return compactionsFailed;
    }

    public AtomicLong getScansTotalInProgress() {
      return scansTotalInProgress;
    }

    public AtomicLong getScanTotalOpenFiles() {
      return scanTotalOpenFiles;
    }

    public AtomicLong getScansTotalKvScanned() {
      return scansTotalKvScanned;
    }

    public AtomicLong getScansTotalKvReturned() {
      return scansTotalKvReturned;
    }

    public AtomicLong getScansTotalKvReturnedBytes() {
      return scansTotalKvReturnedBytes;
    }

    public AtomicLong getIngestTotalEntries() {
      return ingestTotalEntries;
    }

    public AtomicLong getIngestTotalEntriesBytes() {
      return ingestTotalEntriesBytes;
    }

    public AtomicLong getIngestNumTServersHolding() {
      return ingestNumTServersHolding;
    }

    public AtomicLong getIngestTotalEntriesInMem() {
      return ingestTotalEntriesInMem;
    }

    public AtomicLong getIngestBulkImportQueued() {
      return ingestBulkImportQueued;
    }

    public AtomicLong getIngestBulkImportRunning() {
      return ingestBulkImportRunning;
    }

    public AtomicLong getTotalMinCQueued() {
      return totalMinCQueued;
    }

    public AtomicLong getTotalMinCRunning() {
      return totalMinCRunning;
    }

    public AtomicLong getTotalMinCCompleted() {
      return totalMinCCompleted;
    }

    public AtomicLong getTotalFateSubmitted() {
      return totalFateSubmitted;
    }

    public AtomicLong getTotalFateRunning() {
      return totalFateRunning;
    }

    public AtomicLong getTotalServersLowMem() {
      return totalServersLowMem;
    }
  }

  public static class ObfuscatedTabletId extends TabletIdImpl {

    public ObfuscatedTabletId(KeyExtent ke) {
      super(ke);
    }

    @Override
    public String toString() {
      return this.toKeyExtent().obscured();
    }

  }

  public static class SanitizedTabletInformation implements TabletInformation {
    private final TabletInformation tabletInfo;

    public SanitizedTabletInformation(TabletInformation tabletInfo) {
      super();
      this.tabletInfo = tabletInfo;
    }

    @Override
    public TabletId getTabletId() {
      return new ObfuscatedTabletId(((TabletIdImpl) tabletInfo.getTabletId()).toKeyExtent());
    }

    @Override
    public int getNumFiles() {
      return tabletInfo.getNumFiles();
    }

    @Override
    public int getNumWalLogs() {
      return tabletInfo.getNumWalLogs();
    }

    @Override
    public long getEstimatedEntries() {
      return tabletInfo.getEstimatedEntries();
    }

    @Override
    public long getEstimatedSize() {
      return tabletInfo.getEstimatedSize();
    }

    @Override
    public String getTabletState() {
      return tabletInfo.getTabletState();
    }

    @Override
    public Optional<String> getLocation() {
      return tabletInfo.getLocation();
    }

    @Override
    public String getTabletDir() {
      return tabletInfo.getTabletDir();
    }

    @Override
    public TabletAvailability getTabletAvailability() {
      return tabletInfo.getTabletAvailability();
    }

    @Override
    public TabletMergeabilityInfo getTabletMergeabilityInfo() {
      return tabletInfo.getTabletMergeabilityInfo();
    }

  }

  public static class TableSummary {

    private final AtomicLong totalEntries = new AtomicLong();
    private final AtomicLong totalSizeOnDisk = new AtomicLong();
    private final AtomicLong totalFiles = new AtomicLong();
    private final AtomicLong totalWals = new AtomicLong();
    private final AtomicLong totalTablets = new AtomicLong();
    private final AtomicLong availableAlways = new AtomicLong();
    private final AtomicLong availableOnDemand = new AtomicLong();
    private final AtomicLong availableNever = new AtomicLong();
    private final AtomicLong totalAssignedTablets = new AtomicLong();
    private final AtomicLong totalAssignedToDeadServerTablets = new AtomicLong();
    private final AtomicLong totalHostedTablets = new AtomicLong();
    private final AtomicLong totalSuspendedTablets = new AtomicLong();
    private final AtomicLong totalUnassignedTablets = new AtomicLong();
    private final AtomicLong totalEmptyTablets = new AtomicLong();
    private String tableName;

    public TableSummary(String tableName) {
      this.tableName = tableName;
    }

    public long getTotalEntries() {
      return totalEntries.get();
    }

    public long getTotalSizeOnDisk() {
      return totalSizeOnDisk.get();
    }

    public long getTotalFiles() {
      return totalFiles.get();
    }

    public long getTotalWals() {
      return totalWals.get();
    }

    public long getTotalTablets() {
      return totalTablets.get();
    }

    public long getAvailableAlways() {
      return availableAlways.get();
    }

    public long getAvailableOnDemand() {
      return availableOnDemand.get();
    }

    public long getAvailableNever() {
      return availableNever.get();
    }

    public long getTotalAssignedTablets() {
      return totalAssignedTablets.get();
    }

    public long getTotalAssignedToDeadServerTablets() {
      return totalAssignedToDeadServerTablets.get();
    }

    public long getTotalHostedTablets() {
      return totalHostedTablets.get();
    }

    public long getTotalSuspendedTablets() {
      return totalSuspendedTablets.get();
    }

    public long getTotalUnassignedTablets() {
      return totalUnassignedTablets.get();
    }

    public String getTableName() {
      return tableName;
    }

    public void addTablet(TabletInformation info, InstanceOverview io) {
      totalEntries.addAndGet(info.getEstimatedEntries());
      io.getNumKVs().addAndGet(info.getEstimatedEntries());
      if (info.getNumFiles() == 0 && info.getNumWalLogs() == 0) {
        totalEmptyTablets.incrementAndGet();
      }
      totalSizeOnDisk.addAndGet(info.getEstimatedSize());
      io.getTotalFileSize().addAndGet(info.getEstimatedSize());
      totalFiles.addAndGet(info.getNumFiles());
      io.getNumFiles().addAndGet(info.getNumFiles());
      totalWals.addAndGet(info.getNumWalLogs());
      totalTablets.addAndGet(1);
      io.getNumTablets().incrementAndGet();
      switch (info.getTabletAvailability()) {
        case HOSTED:
          availableAlways.addAndGet(1);
          break;
        case ONDEMAND:
          availableOnDemand.addAndGet(1);
          break;
        case UNHOSTED:
          availableNever.addAndGet(1);
          break;
        default:
          throw new RuntimeException("Error processing TabletInformation, unknown availability: "
              + info.getTabletAvailability());
      }
      TabletState state = TabletState.valueOf(info.getTabletState());
      switch (state) {
        case ASSIGNED:
          totalAssignedTablets.addAndGet(1);
          break;
        case ASSIGNED_TO_DEAD_SERVER:
          totalAssignedToDeadServerTablets.addAndGet(1);
          io.getTabletsAssignedToDeadTServers().incrementAndGet();
          break;
        case HOSTED:
          totalHostedTablets.addAndGet(1);
          break;
        case SUSPENDED:
          totalSuspendedTablets.addAndGet(1);
          io.getTotalSuspendedTablets().incrementAndGet();
          break;
        case UNASSIGNED:
          totalUnassignedTablets.addAndGet(1);
          break;
        default:
          throw new RuntimeException(
              "Error processing TabletInformation, unknown state: " + info.getTabletState());
      }
    }
  }

  public static class ProcessSummary {
    private final Set<ServerId> responded = ConcurrentHashMap.newKeySet();
    private final Set<ServerId> notResponded = ConcurrentHashMap.newKeySet();

    public void addResponded(ServerId server) {
      notResponded.remove(server);
      responded.add(server);
    }

    public void addNotResponded(ServerId server) {
      responded.remove(server);
      notResponded.add(server);
    }

    public long getTotal() {
      return this.responded.size() + this.notResponded.size();
    }

    public long getResponded() {
      return this.responded.size();
    }

  }

  // Object that serves as a TopN view of the RunningCompactions, ordered by
  // RunningCompaction start time. The first entry in this Set should be the
  // oldest RunningCompaction.
  public static class TimeOrderedRunningCompactionSet {

    public static final Comparator<RunningCompactionInfo> OLDEST_FIRST_COMPARATOR =
        Comparator.comparingLong(RunningCompactionInfo::getStartTime).thenComparing(rc -> rc.ecid);

    private final ConcurrentSkipListSet<RunningCompactionInfo> compactions =
        new ConcurrentSkipListSet<>(OLDEST_FIRST_COMPARATOR);

    // Tracking size here as ConcurrentSkipListSet.size() is not constant time
    private final AtomicInteger size = new AtomicInteger(0);

    private final int limit;

    public TimeOrderedRunningCompactionSet(int limit) {
      this.limit = limit;
    }

    public int size() {
      return size.get();
    }

    public boolean add(RunningCompactionInfo e) {
      boolean added = compactions.add(e);
      if (added) {
        if (size.incrementAndGet() > this.limit) {
          this.remove(compactions.last());
        }
      }
      return added;
    }

    public boolean remove(Object o) {
      boolean removed = compactions.remove(o);
      if (removed) {
        size.decrementAndGet();
      }
      return removed;
    }

    public Iterator<RunningCompactionInfo> iterator() {
      return compactions.iterator();
    }

    public Stream<RunningCompactionInfo> stream() {
      return compactions.stream();
    }

  }

  public record CompactionTableSummary(String tableId, String tableName, long running) {
  }

  public record CompactionGroupSummary(String groupId, long running) {
  }

  public enum AlertPriority {
    Critical, High, Info;
  }

  public enum AlertCategory {
    Configuration, Monitor, Resource, Table;
  }

  public class RecoveryOverview {

    private final AtomicBoolean rootTabletRecovering = new AtomicBoolean(false);
    private final AtomicLong metadataTabletsRecovering = new AtomicLong(0);
    private final AtomicLong userTabletsRecovering = new AtomicLong(0);

    public void setRootTabletRecovering(boolean recover) {
      rootTabletRecovering.compareAndExchange(false, recover);
    }

    public boolean getRootTabletRecovering() {
      return rootTabletRecovering.get();
    }

    public long getMetadataTabletsRecovering() {
      return metadataTabletsRecovering.get();
    }

    public void setMetadataTabletsRecovering(long recover) {
      metadataTabletsRecovering.compareAndSet(0, recover);
    }

    public long getUserTabletsRecovering() {
      return userTabletsRecovering.get();
    }

    public void setUserTabletsRecovering(long recover) {
      userTabletsRecovering.compareAndSet(0, recover);
    }
  }

  public record LogSorts(String server, String resourceGroup, String type, Number inProgress,
      Number avgProgress, Number longestDuration) {
  }

  public record TabletRecoveries(String server, String resourceGroup, Number started,
      Number completed, Number failed, Number inProgress, Number mutationsReplayed) {
  }

  public record TabletNeedingRecovery(String tableId, String tabletId, String tabletDir,
      String location) {
  }

  public class RecoveryInformation {
    private final RecoveryOverview overview = new RecoveryOverview();
    private final List<TabletNeedingRecovery> tabletsNeedingRecovery = new ArrayList<>();
    private final List<LogSorts> serversPerformingLogSorting = new ArrayList<>();
    private final List<TabletRecoveries> serversRecoveringTablets = new ArrayList<>();

    public RecoveryOverview getOverview() {
      return overview;
    }

    public List<LogSorts> getServersSortingLogs() {
      return serversPerformingLogSorting;
    }

    public List<TabletRecoveries> getServersRecoveringTablets() {
      return serversRecoveringTablets;
    }

    public List<TabletNeedingRecovery> getTabletsNeedingRecovery() {
      return tabletsNeedingRecovery;
    }
  }

  public enum LockRangeType {
    FULL, PARTIAL;
  }

  public record FateTransaction(FateInstanceType type, FateOperation op, String id, TStatus status,
      long created, List<String> heldLocks, List<String> waitingLocks, LockRangeType lockRange) {
  }

  public record Scan(String server, String type, String resourceGroup, String tableId,
      long sessionId, String client, String user, String state, String scanType, long age,
      long idleTime) {
  }

  public record FetchCycleTimes(long durationMs, long finishTime) {
  }

  private static final Logger LOG = LoggerFactory.getLogger(SystemInformation.class);
  private static final String UNKNOWN_RESOURCE_GROUP = "unknown";

  record QueueResourceGroupResolution(String name, boolean matched) {
  }

  static String resolveResourceGroupName(String formattedName, Collection<String> configuredNames) {
    String match = null;
    for (String configuredName : configuredNames) {
      if (MetricsUtil.formatString(configuredName).equals(formattedName)) {
        if (match != null) {
          return null;
        }
        match = configuredName;
      }
    }
    return match;
  }

  static QueueResourceGroupResolution resolveQueueResourceGroupName(String formattedName,
      Collection<String> configuredNames) {
    if (formattedName == null) {
      return new QueueResourceGroupResolution(UNKNOWN_RESOURCE_GROUP, false);
    }
    String match = resolveResourceGroupName(formattedName, configuredNames);
    return match == null ? new QueueResourceGroupResolution(UNKNOWN_RESOURCE_GROUP, false)
        : new QueueResourceGroupResolution(match, true);
  }

  static QueueResourceGroupResolution recordQueuedCompactionMetric(Map<String,Long> queuedMetrics,
      String formattedName, Collection<String> configuredNames, long queued) {
    QueueResourceGroupResolution resolution =
        resolveQueueResourceGroupName(formattedName, configuredNames);
    queuedMetrics.put(resolution.name(), queued);
    return resolution;
  }

  private final ServerContext ctx;
  private final Cache<ServerId,MetricResponse> allMetrics;

  private final Set<String> resourceGroups = ConcurrentHashMap.newKeySet();
  private final Set<ServerId> problemHosts = ConcurrentHashMap.newKeySet();
  private final Set<ServerId> metricProblemHosts = ConcurrentHashMap.newKeySet();
  // Servers whose metrics fetch failed in this refresh. Unlike problemHosts, this excludes
  // servers retained from earlier refreshes.
  private final Set<ServerId> metricErrorHosts = ConcurrentHashMap.newKeySet();
  private final Set<ServerId> retainedProblemHosts = ConcurrentHashMap.newKeySet();
  private final Set<ServerId> managers = ConcurrentHashMap.newKeySet();
  private final AtomicReference<ServerId> gc = new AtomicReference<>();

  // index of resource group name to set of servers
  private final Map<String,Set<ServerId>> compactors = new ConcurrentHashMap<>();
  private final Map<String,Set<ServerId>> sservers = new ConcurrentHashMap<>();
  private final Map<String,Set<ServerId>> tservers = new ConcurrentHashMap<>();

  // Compaction Information
  private final Map<String,Long> queuedRgCompactions = new ConcurrentHashMap<>();

  protected final Map<String,TimeOrderedRunningCompactionSet> longRunningCompactionsByRg =
      new ConcurrentHashMap<>();

  protected final Map<TableId,LongAdder> runningCompactionsPerTable = new ConcurrentHashMap<>();
  protected final Map<String,LongAdder> runningCompactionsPerGroup = new ConcurrentHashMap<>();

  private final List<CompactionTableSummary> tableCompactions = new ArrayList<>();

  // Table Information
  private final Map<TableId,TableSummary> tables = new ConcurrentHashMap<>();
  private final Map<TableId,List<TabletInformation>> tablets = new ConcurrentHashMap<>();
  private final RecoveryInformation recoveries = new RecoveryInformation();

  // Scan Information
  private final Set<Scan> activeScans = ConcurrentHashMap.newKeySet();

  // Deployment Overview
  private final Map<ResourceGroupId,Map<ServerId.Type,ProcessSummary>> deployment =
      new ConcurrentHashMap<>();

  private final Map<AlertPriority,Map<AlertCategory,Set<String>>> alerts =
      new EnumMap<>(AlertPriority.class);
  private final EnumMap<AlertPriority,AtomicLong> alertCounts = new EnumMap<>(AlertPriority.class);

  private final Set<String> configuredCompactionResourceGroups = ConcurrentHashMap.newKeySet();
  private final Map<CompactionServiceId,Set<String>> compactionServiceGroups =
      new ConcurrentHashMap<>();
  private final Map<SystemTables,Set<CompactionServiceId>> systemTableCompactionServices =
      new ConcurrentHashMap<>();

  private final List<FateTransaction> fateTransactions = new ArrayList<>();

  private final EnumMap<ServerId.Type,Status> componentStatuses =
      new EnumMap<>(ServerId.Type.class);
  private final EnumMap<TableDataFactory.TableName,Supplier<TableData>> serverMetricsView =
      new EnumMap<>(TableDataFactory.TableName.class);
  private DeploymentOverview deploymentOverview = new DeploymentOverview(List.of());
  private String managerGoalState;
  private final int rgLongRunningCompactionSize;
  private FetchCycleTimes timing = null;

  private final InstanceOverview instanceOverview = new InstanceOverview();

  public SystemInformation(Cache<ServerId,MetricResponse> allMetrics, ServerContext ctx) {
    this.allMetrics = allMetrics;
    this.ctx = ctx;
    this.rgLongRunningCompactionSize =
        this.ctx.getConfiguration().getCount(Property.MONITOR_LONG_RUNNING_COMPACTION_LIMIT);
    resetAlertCounts();
  }

  public void clear() {
    resourceGroups.clear();
    problemHosts.clear();
    metricProblemHosts.clear();
    metricErrorHosts.clear();
    retainedProblemHosts.clear();
    managers.clear();
    compactors.clear();
    sservers.clear();
    tservers.clear();
    queuedRgCompactions.clear();
    longRunningCompactionsByRg.clear();
    tables.clear();
    tablets.clear();
    deployment.clear();
    alerts.clear();
    runningCompactionsPerGroup.clear();
    runningCompactionsPerTable.clear();
    tableCompactions.clear();
    configuredCompactionResourceGroups.clear();
    compactionServiceGroups.clear();
    systemTableCompactionServices.clear();
    componentStatuses.clear();
    managerGoalState = null;
    serverMetricsView.clear();
    fateTransactions.clear();
    activeScans.clear();
    resetAlertCounts();
  }

  public void addAlert(AlertPriority pri, AlertCategory cat, String msg) {
    alerts.computeIfAbsent(pri, k -> new EnumMap<>(AlertCategory.class))
        .computeIfAbsent(cat, k -> new TreeSet<>()).add(msg);
  }

  public void removeAlert(AlertPriority pri, AlertCategory cat, String part) {
    alerts.getOrDefault(pri, new EnumMap<>(AlertCategory.class))
        .getOrDefault(cat, new HashSet<String>()).removeIf(s -> s.contains(part));
  }

  private void resetAlertCounts() {
    for (AlertPriority pri : AlertPriority.values()) {
      alertCounts.computeIfAbsent(pri, k -> new AtomicLong(0)).set(0);
    }
  }

  private void computeAlertCounts() {
    for (AlertPriority pri : AlertPriority.values()) {
      long count = 0;
      Map<AlertCategory,Set<String>> cats = alerts.get(pri);
      if (cats != null) {
        for (AlertCategory cat : AlertCategory.values()) {
          Set<String> messages = cats.get(cat);
          if (messages != null) {
            count += messages.size();
          }
        }
      }
      alertCounts.get(pri).set(count);
    }
  }

  private void captureRecoveriesInProgress(final ServerId server, final MetricResponse response) {
    if (TableDataFactory.hasMetricData(response)) {
      Number logSortsInProgress = 0;
      Number logSortsAvgProgress = 0;
      Number logSortsLongestRuntime = 0;
      Number tabletRecoveriesStarted = 0;
      Number tabletRecoveriesCompleted = 0;
      Number tabletRecoveriesFailed = 0;
      Number tabletRecoveriesInProgress = 0;
      Number tabletRecoveriesMutationsReplayed = 0;
      for (ByteBuffer bb : response.getMetrics()) {
        final FMetric fm = FMetric.getRootAsFMetric(bb);
        final String name = fm.name();
        final Metric m = Metric.fromName(name);
        switch (m) {
          case RECOVERIES_SORTS_IN_PROGRESS:
            logSortsInProgress = getMetricValue(fm);
            break;
          case RECOVERIES_SORTS_AVG_PROGRESS:
            logSortsAvgProgress = getMetricValue(fm);
            break;
          case RECOVERIES_SORTS_LONGEST_RUNTIME:
            logSortsLongestRuntime = getMetricValue(fm);
            break;
          case RECOVERIES_TABLETS_STARTED:
            tabletRecoveriesStarted = getMetricValue(fm);
            break;
          case RECOVERIES_TABLETS_COMPLETED:
            tabletRecoveriesCompleted = getMetricValue(fm);
            break;
          case RECOVERIES_TABLETS_FAILED:
            tabletRecoveriesFailed = getMetricValue(fm);
            break;
          case RECOVERIES_TABLETS_IN_PROGRESS:
            tabletRecoveriesInProgress = getMetricValue(fm);
            break;
          case RECOVERIES_TABLETS_MUTATIONS_REPLAYED:
            tabletRecoveriesMutationsReplayed = getMetricValue(fm);
            break;
          default:
            break;
        }
      }
      if (logSortsInProgress.longValue() > 0) {
        this.recoveries.getServersSortingLogs()
            .add(new LogSorts(server.toHostPortString(), server.getResourceGroup().canonical(),
                server.getType().name(), logSortsInProgress, logSortsAvgProgress,
                logSortsLongestRuntime));
      }
      if (tabletRecoveriesInProgress.longValue() > 0) {
        this.recoveries.getServersRecoveringTablets()
            .add(new TabletRecoveries(server.toHostPortString(),
                server.getResourceGroup().canonical(), tabletRecoveriesStarted.longValue(),
                tabletRecoveriesCompleted.longValue(), tabletRecoveriesFailed.longValue(),
                tabletRecoveriesInProgress.longValue(),
                tabletRecoveriesMutationsReplayed.longValue()));
      }
    }
  }

  private TableData createCompactionQueueSummary(final Set<ServerId> managers) {

    final Column COMPACTION_QUEUE_COL =
        new Column(TableDataFactory.RG_COL_KEY, "Compaction Queue", "Compaction Queue", "");
    final Column COMPACTIONS_RUNNING_COL =
        new Column("compactions.running", "Compactions Running", "Compactions Running", "");
    final Column COMPACTORS_RUNNING_COL =
        new Column("compactors.running", "Compactor Processes", "Count of compactor processes", "");

    Set<String> queuesWithoutMetrics = new HashSet<>();
    List<ColumnFactory> cols = new ArrayList<>(3);
    cols.add(new ColumnFactory() {

      @Override
      public Column getColumn() {
        return COMPACTION_QUEUE_COL;
      }

      @Override
      public Object getRowData(ServerId sid, MetricResponse mr,
          Map<String,List<FMetric>> serverMetrics) {
        return sid.getResourceGroup().canonical();
      }
    });

    // take a snapshot of the data to avoid race conditions w/ clear()
    Map<String,Integer> compactorsCount = new HashMap<>();
    compactors.forEach((rg, compatorSet) -> compactorsCount.put(rg, compatorSet.size()));

    cols.add(new ColumnFactory() {
      @Override
      public Column getColumn() {
        return COMPACTORS_RUNNING_COL;
      }

      @Override
      public Object getRowData(ServerId sid, MetricResponse mr,
          Map<String,List<FMetric>> serverMetrics) {
        return compactorsCount.getOrDefault(sid.getResourceGroup().canonical(), 0);
      }
    });

    // take a snapshot of the data to avoid race conditions w/ clear()
    Map<String,Long> rcpgSnapshot = new HashMap<>();
    runningCompactionsPerGroup.forEach((rg, adder) -> rcpgSnapshot.put(rg, adder.sum()));

    cols.add(new ColumnFactory() {
      @Override
      public Column getColumn() {
        return COMPACTIONS_RUNNING_COL;
      }

      @Override
      public Object getRowData(ServerId sid, MetricResponse mr,
          Map<String,List<FMetric>> serverMetrics) {
        var rg = sid.getResourceGroup().canonical();
        long compactors = compactorsCount.getOrDefault(rg, 0);
        long running = rcpgSnapshot.getOrDefault(rg, 0L);
        // May sample more running compactions that actual compactors because of race conditions,
        // so limit by the number of actual compactors.
        return Math.min(compactors, running);
      }
    });

    queuesWithoutMetrics.addAll(compactorsCount.keySet());
    queuesWithoutMetrics.addAll(rcpgSnapshot.keySet());
    queuesWithoutMetrics.addAll(configuredCompactionResourceGroups);

    cols.addAll(TableDataFactory.columnsFor(TableDataFactory.TableName.COORDINATOR_QUEUES, false));

    // Construct a Map of MetricResponses by Queue. This method will take
    // the provided MetricResponse and construct new ones that contain
    // only the metrics with the "queue.id" tag in addition to the common
    // server information (address, resource group, etc.).
    Map<ServerId,MetricResponse> qm = new HashMap<>();

    for (ServerId manager : managers) {
      MetricResponse response = allMetrics.getIfPresent(manager);
      if (response != null && response.getMetrics() != null) {

        FMetric fm = new FMetric();
        FTag t = new FTag();
        for (final ByteBuffer binary : response.getMetrics()) {
          fm = FMetric.getRootAsFMetric(binary, fm);
          String formattedQueueName = null;
          for (int i = 0; i < fm.tagsLength(); i++) {
            t = fm.tags(t, i);
            if (t.key().equals(QUEUE_TAG_KEY)) {
              formattedQueueName = t.value();
              break;
            }
          }
          if (formattedQueueName != null) {
            String queueName =
                resolveResourceGroupName(formattedQueueName, configuredCompactionResourceGroups);
            if (queueName != null) {
              queuesWithoutMetrics.remove(queueName);
              // For these MetricResponse objects we are going to put the queueId value
              // in the place of the resource group, we'll update the column information
              // for the resource group below.
              ServerId sid = new ServerId(manager.getType(), ResourceGroupId.of(queueName),
                  manager.getHost(), manager.getPort());
              qm.computeIfAbsent(sid, (k) -> new MetricResponse(response.getServerType(),
                  response.getServer(), queueName, response.getTimestamp(), new ArrayList<>()))
                  .addToMetrics(binary);
            } else {
              LOG.warn("Ignoring compaction queue metric with invalid resource group tag {}",
                  formattedQueueName);
            }
          }
        }
      }
    }

    final String bogusServer = "bogusServer_da39a3ee5e6b4b0d3255bfef95601890afd80709";

    // if there are no metrics but compactors are running or groups are configured, still want to
    // display a row for the compaction queue
    queuesWithoutMetrics.forEach(queue -> {
      ServerId sid =
          new ServerId(ServerId.Type.MANAGER, ResourceGroupId.of(queue), bogusServer, 9999);
      qm.put(sid, new MetricResponse(MetricSource.MANAGER, bogusServer, queue,
          System.currentTimeMillis(), new ArrayList<>()));
    });

    if (!qm.isEmpty()) {
      // Create a ServersView object from the MetricResponse for each queue
      TableData tableData = TableDataFactory.forColumns(qm.keySet(), qm, cols);
      tableData.data().forEach(row -> row.put(TableDataFactory.LINK_RG_COL_KEY, ""));
      return tableData;
    }
    return TableDataFactory.forColumns(Set.of(), Map.of(), cols);
  }

  public void processResponse(final ServerId server, final MetricResponse response) {
    problemHosts.remove(server);
    metricProblemHosts.remove(server);
    retainedProblemHosts.remove(server);
    allMetrics.put(server, response);
    resourceGroups.add(response.getResourceGroup());
    deployment.computeIfAbsent(server.getResourceGroup(), g -> new ConcurrentHashMap<>())
        .computeIfAbsent(server.getType(), t -> new ProcessSummary()).addResponded(server);
    captureRecoveriesInProgress(server, response);
    FMetric flatbuffer = new FMetric();
    FTag tag = new FTag();
    switch (response.getServerType()) {
      case COMPACTOR:
        compactors
            .computeIfAbsent(response.getResourceGroup(), (rg) -> ConcurrentHashMap.newKeySet())
            .add(server);
        for (ByteBuffer binary : response.getMetrics()) {
          flatbuffer = FMetric.getRootAsFMetric(binary, flatbuffer);
          final String metricName = flatbuffer.name();
          if (metricName.equals(Metric.COMPACTOR_MAJC_IN_PROGRESS.getName())) {
            long running = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getCompactionsRunning().addAndGet(running);
          } else if (metricName.equals(Metric.COMPACTOR_MAJC_FAILED.getName())) {
            long failed = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getCompactionsFailed().addAndGet(failed);
          } else if (metricName.equals(Metric.LOW_MEMORY.getName())) {
            long lowMem = getMetricValue(flatbuffer).longValue();
            if (lowMem > 0) {
              this.instanceOverview.getTotalServersLowMem().incrementAndGet();
            }
          } else if (metricName.equals(Metric.COMPACTOR_MAJC_FAILURES_CONSECUTIVE.getName())) {
            boolean failures = getMetricValue(flatbuffer).longValue() > 0;
            if (failures) {
              addAlert(Info, Resource,
                  "Compactor has had " + failures + " consecutive failures: " + server.toString());
            }
          }
        }
        break;
      case GARBAGE_COLLECTOR:
        if (gc.get() == null || !gc.get().equals(server)) {
          gc.set(server);
        }
        for (ByteBuffer binary : response.getMetrics()) {
          flatbuffer = FMetric.getRootAsFMetric(binary, flatbuffer);
          final String metricName = flatbuffer.name();
          if (metricName.equals(Metric.LOW_MEMORY.getName())) {
            long lowMem = getMetricValue(flatbuffer).longValue();
            if (lowMem > 0) {
              this.instanceOverview.getTotalServersLowMem().incrementAndGet();
            }
            break;
          }
        }
        break;
      case MANAGER:
        managers.add(server);
        for (ByteBuffer binary : response.getMetrics()) {
          flatbuffer = FMetric.getRootAsFMetric(binary, flatbuffer);
          final String metricName = flatbuffer.name();
          if (metricName.equals(Metric.MANAGER_ROOT_TGW_RECOVERY.getName())) {
            boolean recovering = getMetricValue(flatbuffer).longValue() > 0;
            this.recoveries.getOverview().setRootTabletRecovering(recovering);
            if (recovering) {
              this.instanceOverview.getTabletsNeedingRecovery().incrementAndGet();
              addAlert(Critical, Table, "The root table requires recovery");
            }
          } else if (metricName.equals(Metric.MANAGER_META_TGW_RECOVERY.getName())) {
            long tablets = getMetricValue(flatbuffer).longValue();
            this.recoveries.getOverview().setMetadataTabletsRecovering(tablets);
            this.instanceOverview.getTabletsNeedingRecovery().addAndGet(tablets);
            if (tablets > 0) {
              addAlert(Critical, Table,
                  "At least " + tablets + " metadata table tablets require recovery");
            }
          } else if (metricName.equals(Metric.MANAGER_USER_TGW_RECOVERY.getName())) {
            long tablets = getMetricValue(flatbuffer).longValue();
            this.recoveries.getOverview().setUserTabletsRecovering(tablets);
            this.instanceOverview.getTabletsNeedingRecovery().addAndGet(tablets);
            if (tablets > 0) {
              addAlert(High, Table, "At least " + tablets + " user table tablets require recovery");
            }
          } else if (metricName.equals(Metric.COMPACTION_ROOT_SVC_ERRORS.getName())
              || metricName.equals(Metric.COMPACTION_META_SVC_ERRORS.getName())
              || metricName.equals(Metric.COMPACTION_USER_SVC_ERRORS.getName())) {
            long compactionServiceErrors = getMetricValue(flatbuffer).longValue();
            if (compactionServiceErrors > 0) {
              addAlert(Critical, Configuration,
                  "A compaction service configuration is invalid. Check the Manager log.");
            }
          } else if (metricName.equals(Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_QUEUED.getName())) {
            long queued = getMetricValue(flatbuffer).longValue();
            String formattedQueueName = null;
            for (int i = 0; i < flatbuffer.tagsLength(); i++) {
              tag = flatbuffer.tags(tag, i);
              if (tag.key().equals(QUEUE_TAG_KEY)) {
                formattedQueueName = tag.value();
                break;
              }
            }
            QueueResourceGroupResolution resolution =
                recordQueuedCompactionMetric(queuedRgCompactions, formattedQueueName,
                    configuredCompactionResourceGroups, queued);
            if (!resolution.matched() && formattedQueueName != null) {
              LOG.warn("Using unknown resource group for compaction queue metric with invalid "
                  + "tag {}", formattedQueueName);
            }
            this.instanceOverview.getCompactionsQueued().addAndGet(queued);
          } else if (metricName
              .equals(Metric.COMPACTOR_JOB_PRIORITY_QUEUE_JOBS_DEQUEUED.getName())) {
            long dequeued = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getCompactionsDequeued().addAndGet(dequeued);
          } else if (metricName.equals(Metric.LOW_MEMORY.getName())) {
            long lowMem = getMetricValue(flatbuffer).longValue();
            if (lowMem > 0) {
              this.instanceOverview.getTotalServersLowMem().incrementAndGet();
            }
          }
        }
        break;
      case SCAN_SERVER:
        sservers.computeIfAbsent(response.getResourceGroup(), (rg) -> ConcurrentHashMap.newKeySet())
            .add(server);
        for (ByteBuffer binary : response.getMetrics()) {
          flatbuffer = FMetric.getRootAsFMetric(binary, flatbuffer);
          final String metricName = flatbuffer.name();
          if (metricName.equals(Metric.SCAN_OPEN_FILES.getName())) {
            long files = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getScanTotalOpenFiles().addAndGet(files);
          } else if (metricName.equals(Metric.SCAN_SCANNED_ENTRIES.getName())) {
            long scanned = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getScansTotalKvScanned().addAndGet(scanned);
          } else if (metricName.equals(Metric.SCAN_QUERY_SCAN_RESULTS.getName())) {
            long results = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getScansTotalKvReturned().addAndGet(results);
          } else if (metricName.equals(Metric.SCAN_QUERY_SCAN_RESULTS_BYTES.getName())) {
            long resultSize = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getScansTotalKvReturnedBytes().addAndGet(resultSize);
          } else if (metricName.equals(Metric.LOW_MEMORY.getName())) {
            long lowMem = getMetricValue(flatbuffer).longValue();
            if (lowMem > 0) {
              this.instanceOverview.getTotalServersLowMem().incrementAndGet();
            }
          }
        }
        break;
      case TABLET_SERVER:
        tservers.computeIfAbsent(response.getResourceGroup(), (rg) -> ConcurrentHashMap.newKeySet())
            .add(server);
        for (ByteBuffer binary : response.getMetrics()) {
          flatbuffer = FMetric.getRootAsFMetric(binary, flatbuffer);
          final String metricName = flatbuffer.name();
          if (metricName.equals(Metric.SCAN_OPEN_FILES.getName())) {
            long files = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getScanTotalOpenFiles().addAndGet(files);
          } else if (metricName.equals(Metric.SCAN_SCANNED_ENTRIES.getName())) {
            long scanned = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getScansTotalKvScanned().addAndGet(scanned);
          } else if (metricName.equals(Metric.SCAN_QUERY_SCAN_RESULTS.getName())) {
            long results = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getScansTotalKvReturned().addAndGet(results);
          } else if (metricName.equals(Metric.SCAN_QUERY_SCAN_RESULTS_BYTES.getName())) {
            long resultSize = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getScansTotalKvReturnedBytes().addAndGet(resultSize);
          } else if (metricName.equals(Metric.TSERVER_HOLD.getName())) {
            long held = getMetricValue(flatbuffer).longValue();
            if (held > 0) {
              this.instanceOverview.ingestNumTServersHolding.incrementAndGet();
            }
          } else if (metricName.equals(Metric.TSERVER_INGEST_ENTRIES.getName())) {
            long ingestEntries = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getIngestTotalEntries().addAndGet(ingestEntries);
          } else if (metricName.equals(Metric.TSERVER_INGEST_BYTES.getName())) {
            long ingestEntriesBytes = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getIngestTotalEntriesBytes().addAndGet(ingestEntriesBytes);
          } else if (metricName.equals(Metric.TSERVER_MEM_ENTRIES.getName())) {
            long entriesInMem = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getIngestTotalEntriesInMem().addAndGet(entriesInMem);
          } else if (metricName.equals(Metric.TSERVER_MINC_QUEUED.getName())) {
            long mincQueued = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getTotalMinCQueued().addAndGet(mincQueued);
          } else if (metricName.equals(Metric.TSERVER_MINC_RUNNING.getName())) {
            long mincRunning = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getTotalMinCRunning().addAndGet(mincRunning);
          } else if (metricName.equals(Metric.TSERVER_MINC_TOTAL.getName())) {
            long mincCompleted = getMetricValue(flatbuffer).longValue();
            this.instanceOverview.getTotalMinCCompleted().addAndGet(mincCompleted);
          } else if (metricName.equals(Metric.LOW_MEMORY.getName())) {
            long lowMem = getMetricValue(flatbuffer).longValue();
            if (lowMem > 0) {
              this.instanceOverview.getTotalServersLowMem().incrementAndGet();
            }
          }
        }
        break;
      default:
        LOG.error("Unhandled server type in fetch metric response: {}", response.getServerType());
        break;
    }
  }

  public void processExternalCompaction(TExternalCompaction tec) {
    var tableId = KeyExtent.fromThrift(tec.getJob().getExtent()).tableId();
    runningCompactionsPerTable.computeIfAbsent(tableId, t -> new LongAdder()).increment();
    runningCompactionsPerGroup.computeIfAbsent(tec.getGroupName(), t -> new LongAdder())
        .increment();

    this.longRunningCompactionsByRg
        .computeIfAbsent(tec.getGroupName(),
            k -> new TimeOrderedRunningCompactionSet(rgLongRunningCompactionSize))
        .add(new RunningCompactionInfo(tec));
  }

  public void processTabletInformation(TableId tableId, String tableName, TabletInformation info) {
    final SanitizedTabletInformation sti = new SanitizedTabletInformation(info);
    tablets.computeIfAbsent(tableId, (t) -> Collections.synchronizedList(new ArrayList<>()))
        .add(sti);
    tables.computeIfAbsent(tableId, (t) -> new TableSummary(tableName)).addTablet(sti,
        instanceOverview);
    if (sti.getNumWalLogs() > 0) {
      String loc = sti.getLocation().orElse("");
      int idx = loc.indexOf(':');
      if (loc.length() > 0 && idx > 0) {
        try {
          LocationType type = LocationType.valueOf(loc.substring(0, idx));
          if (type == LocationType.FUTURE) {
            // When the location is future, then recovery either has not occurred yet, or
            // is occurring right now. Location is set to current once recovery is complete.
            this.recoveries.getTabletsNeedingRecovery()
                .add(new TabletNeedingRecovery(info.getTabletId().getTable().canonical(),
                    sti.getTabletId().toString(), sti.getTabletDir(),
                    sti.getLocation().orElse("")));
          } else if (type == LocationType.CURRENT) {
            // If the location type is current, but there is no tserver at that location
            // with a lock, then this tablet needs recovery but has not been assigned a
            // new location yet.
            Set<ServiceLockPath> servers =
                ctx.getServerPaths().getTabletServer(ResourceGroupPredicate.ANY,
                    AddressSelector.exact(HostAndPort.fromString(loc.substring(idx + 1))), true);
            if (servers == null || servers.isEmpty()) {
              this.recoveries.getTabletsNeedingRecovery()
                  .add(new TabletNeedingRecovery(info.getTabletId().getTable().canonical(),
                      sti.getTabletId().toString(), sti.getTabletDir(),
                      sti.getLocation().orElse("")));
            }
          }
        } catch (IllegalArgumentException e) {
          LOG.error("Unable to determine LocationType from wal location: {}", loc);
        }
      } else {
        // No location, but has logs, still needs recovery
        this.recoveries.getTabletsNeedingRecovery()
            .add(new TabletNeedingRecovery(info.getTabletId().getTable().canonical(),
                sti.getTabletId().toString(), sti.getTabletDir(), sti.getLocation().orElse("")));
      }
    }
  }

  public void processFateTransactions(List<TransactionStatus> transactions) {
    transactions.forEach(t -> {
      FateOperation op = t.getFateOp();
      TStatus status = t.getStatus();
      if (status == TStatus.SUBMITTED) {
        instanceOverview.getTotalFateSubmitted().incrementAndGet();
        if (op == FateOperation.TABLE_BULK_IMPORT2) {
          instanceOverview.getIngestBulkImportQueued().incrementAndGet();
        }
      } else if (status == TStatus.IN_PROGRESS) {
        instanceOverview.getTotalFateRunning().incrementAndGet();
        if (op == FateOperation.TABLE_BULK_IMPORT2) {
          instanceOverview.getIngestBulkImportRunning().incrementAndGet();
        }
      }
      fateTransactions
          .add(new FateTransaction(t.getInstanceType(), op, t.getFateId().getTxUUIDStr(), status,
              t.getTimeCreated(), t.getHeldLocks(), t.getWaitingLocks(),
              t.getLockRange().isInfinite() ? LockRangeType.FULL : LockRangeType.PARTIAL));
    });
  }

  public void processError(ServerId server) {
    problemHosts.add(server);
  }

  public void processMetricsError(ServerId server) {
    problemHosts.add(server);
    metricProblemHosts.add(server);
    metricErrorHosts.add(server);
    allMetrics.invalidate(server);
  }

  public void processActiveScans(ServerId server, List<ActiveScan> scans) {
    scans.forEach(s -> {
      activeScans.add(new Scan(server.toHostPortString(), server.getType().name(),
          server.getResourceGroup().canonical(), s.getTableId(), s.getScanId(), s.getClient(),
          s.getUser(), s.getState().name(), s.getType().name(), s.getAge(), s.getIdleTime()));
      instanceOverview.getScansTotalInProgress().incrementAndGet();
    });
  }

  public void retainProblemServer(ServerId server) {
    problemHosts.add(server);
    metricProblemHosts.add(server);
    retainedProblemHosts.add(server);
    resourceGroups.add(server.getResourceGroup().canonical());
  }

  public void addConfiguredCompactionGroups(Map<CompactionServiceId,Set<String>> groupsByService) {
    compactionServiceGroups.putAll(groupsByService);
    groupsByService.values().forEach(configuredCompactionResourceGroups::addAll);
  }

  public void addSystemTableCompactionServices(SystemTables table,
      Set<CompactionServiceId> services) {
    systemTableCompactionServices.put(table, services);
  }

  private void computeAlerts(final List<UpdateTaskFuture> failures,
      final List<UpdateTaskFuture> cancelled) {

    if (failures.size() > 0) {
      addAlert(High, Monitor,
          "There were " + failures.size() + " failures in the last monitor update cycle."
              + " Information displayed may be out of date or missing.");
    }

    if (cancelled.size() > 0) {
      final long monitorFetchTimeout =
          ctx.getConfiguration().getTimeInMillis(Property.MONITOR_FETCH_TIMEOUT);
      String message =
          "Fetching information for Monitor has taken longer than %1$d ms. (%2$d) tasks were cancelled."
              + " Information displayed may be out of date or missing. Resolve the issue causing this or increase property `%3$s`.";
      addAlert(High, Monitor, String.format(message, monitorFetchTimeout, cancelled.size(),
          Property.MONITOR_FETCH_TIMEOUT.getKey()));
    }

    Set<ServerId> failedOrCancelledServers = new HashSet<>();
    Set<TableId> failedOrCancelledTables = new HashSet<>();
    for (UpdateTaskFuture f : failures) {
      switch (f.task().getType()) {
        case COMPACTION:
          addAlert(Info, Monitor,
              "The task to get information about currently running compactions failed");
          break;
        case COMPACTION_RGS:
          addAlert(Info, Monitor,
              "The task to get information about configured compaction resource groups failed");
          break;
        case METRIC:
          ServerId s = ((MetricFetcher) f.task()).getResource();
          failedOrCancelledServers.add(s);
          break;
        case TABLE:
          TableId t = ((TableInformationFetcher) f.task()).getResource();
          failedOrCancelledTables.add(t);
          break;
        default:
          break;
      }
    }

    for (UpdateTaskFuture f : cancelled) {
      switch (f.task().getType()) {
        case COMPACTION:
          addAlert(Info, Monitor,
              "The task to get information about currently running compactions was cancelled");
          break;
        case COMPACTION_RGS:
          addAlert(Info, Monitor,
              "The task to get information about configured compaction resource groups was cancelled");
          break;
        case METRIC:
          ServerId s = ((MetricFetcher) f.task()).getResource();
          failedOrCancelledServers.add(s);
          break;
        case TABLE:
          TableId t = ((TableInformationFetcher) f.task()).getResource();
          failedOrCancelledTables.add(t);
          break;
        default:
          break;
      }
    }

    if (failedOrCancelledServers.size() > 0) {
      addAlert(High, Monitor, failedOrCancelledServers.size()
          + " tasks to get information from servers were failed or cancelled.");
      addAlert(Info, Monitor,
          "The Monitor is not displaying updated information for the following servers: "
              + failedOrCancelledServers);
    }

    if (failedOrCancelledTables.size() > 0) {
      addAlert(High, Monitor, failedOrCancelledTables.size()
          + " tasks to get information for tables were failed or cancelled.");
      addAlert(Info, Monitor,
          "The Monitor is not displaying updated information for the following tables: "
              + failedOrCancelledTables);
    }

    if (managers.isEmpty()) {
      addAlert(Critical, Resource, "No Managers are running");
    }

    if (gc.get() == null) {
      addAlert(Critical, Resource, "Garbage Collector is not running");
    }

    if (problemHosts.size() > 0) {
      addAlert(Info, Resource, "Monitor has not received a response from " + problemHosts.size()
          + " servers recently: " + problemHosts);
    }

    if (metricProblemHosts.size() > 0) {
      addAlert(Info, Resource,
          "Unable to gather information from " + metricProblemHosts.size() + " servers");
    }

    for (ResourceGroupId rg : ctx.resourceGroupOperations().list()) {
      if (rg == ResourceGroupId.DEFAULT) {
        continue;
      }
      if (!compactors.containsKey(rg.canonical()) && !sservers.containsKey(rg.canonical())
          && !tservers.containsKey(rg.canonical())) {
        addAlert(Info, Configuration, "Resource Group " + rg
            + " exists, but no resources assigned. Consider removing the resource group with command `accumulo inst init --remove-resource-groups`");
      }
    }

    tables.forEach((tid, tableSummary) -> {
      var empty = tableSummary.totalEmptyTablets.get();
      if (empty > 0) {
        try {
          addAlert(Info, Table, "Table " + ctx.getQualifiedTableName(tid) + " may have " + empty
              + " tablets that could be merged.");
        } catch (TableNotFoundException e) {
          addAlert(Info, Table,
              "Table " + tid + " may have " + empty + " tablets that could be merged.");
        }
      }
    });

    // Compactors that failed to return metrics in this refresh are still running.
    Set<String> compactorGroups = new HashSet<>(compactors.keySet());
    Stream.concat(metricErrorHosts.stream(), failedOrCancelledServers.stream())
        .filter(serverId -> serverId.getType() == ServerId.Type.COMPACTOR)
        .map(serverId -> serverId.getResourceGroup().canonical()).forEach(compactorGroups::add);

    for (SystemTables table : SystemTables.values()) {
      TableConfiguration tconf = this.ctx.getTableConfiguration(table.tableId());
      String balancerRG = tconf.get(TableLoadBalancer.TABLE_ASSIGNMENT_GROUP_PROPERTY);
      balancerRG = balancerRG == null ? Constants.DEFAULT_RESOURCE_GROUP_NAME : balancerRG;
      if (!tservers.containsKey(balancerRG)) {
        addAlert(Critical, Table,
            "Table " + table.tableName() + " configured to balance tablets in resource group "
                + balancerRG + ", but there are no TabletServers.");
      }

      var services = systemTableCompactionServices.getOrDefault(table, Set.of());

      if (services.isEmpty()) {
        addAlert(Critical, Table, "Unable to determine the compaction services for table "
            + table.tableName() + ", check its compaction dispatcher configuration.");
      }

      for (CompactionServiceId service : services) {
        Set<String> compactionRGs = compactionServiceGroups.get(service);
        if (compactionRGs == null) {
          addAlert(Critical, Table, "Table " + table.tableName()
              + " configured to use compaction service " + service + ", but it does not exist.");
          continue;
        }
        for (String compactionRG : compactionRGs) {
          if (!compactorGroups.contains(compactionRG)) {
            addAlert(Critical, Table,
                "Table " + table.tableName() + " configured to compact tablets in resource group "
                    + compactionRG + ", but there are no Compactors.");
          }
        }
      }
    }

    FMetric flatbuffer = new FMetric();
    long serversWithZombieScans = 0;
    for (Entry<ServerId,MetricResponse> e : allMetrics.asMap().entrySet()) {
      ServerId sid = e.getKey();
      MetricResponse mr = e.getValue();
      if (mr != null) {
        List<ByteBuffer> metrics = mr.getMetrics();
        if (sid.getType() == ServerId.Type.SCAN_SERVER
            || sid.getType() == ServerId.Type.TABLET_SERVER) {
          for (ByteBuffer binary : metrics) {
            flatbuffer = FMetric.getRootAsFMetric(binary, flatbuffer);
            if (flatbuffer.name().equals(Metric.SCAN_ZOMBIE_THREADS.getName())) {
              if (getMetricValue(flatbuffer).longValue() > 0) {
                serversWithZombieScans++;
              }
            }
          }
        }
      }
    }
    if (serversWithZombieScans > 0) {
      addAlert(High, Resource,
          "There are " + serversWithZombieScans + " servers with zombie scan threads");
    }

    for (String rg : getResourceGroups()) {
      Set<ServerId> rgCompactors = this.compactors.get(rg);
      Long numQueued = queuedRgCompactions.get(rg);
      if (numQueued != null && numQueued > 0) {
        if (rgCompactors == null || rgCompactors.size() == 0) {
          addAlert(Critical, Configuration, "Compactor group " + rg + " has " + numQueued
              + " queued compactions but no running compactors");
        } else {
          long idleCompactors = 0;
          FMetric fm = new FMetric();
          for (ServerId compactor : rgCompactors) {
            MetricResponse mr = allMetrics.getIfPresent(compactor);
            if (mr != null) {
              for (final ByteBuffer binary : mr.getMetrics()) {
                fm = FMetric.getRootAsFMetric(binary, fm);
                final String metricName = fm.name();
                if (metricName.equals(Metric.COMPACTOR_MAJC_IN_PROGRESS.getName())) {
                  if (getMetricValue(fm).longValue() == 0) {
                    idleCompactors++;
                  }
                  break;
                }
              }
            }
          }
          if (idleCompactors > 0) {
            addAlert(High, Resource, "Compactor group " + rg + " has queued jobs and "
                + idleCompactors + " idle compactors.");
          }
        }
      }
    }

    for (var compactorGroup : compactors.keySet()) {
      if (!configuredCompactionResourceGroups.contains(compactorGroup)) {
        addAlert(High, Configuration, "Compactor group " + compactorGroup
            + " has running compactors, but no configuration uses them.");
      }
    }

  }

  public void finish(final List<UpdateTaskFuture> failures, final List<UpdateTaskFuture> cancelled,
      long fetchCycleStart) {
    // Update the deployment not-responded numbers based
    // on metric fetch failures for this refresh.
    metricProblemHosts.forEach(serverId -> {
      deployment.computeIfAbsent(serverId.getResourceGroup(), g -> new ConcurrentHashMap<>())
          .computeIfAbsent(serverId.getType(), t -> new ProcessSummary()).addNotResponded(serverId);
    });

    computeAlerts(failures, cancelled);

    componentStatuses.clear();
    for (final ServerId.Type type : ServerId.Type.values()) {
      if (type == ServerId.Type.MONITOR) {
        continue;
      }
      componentStatuses.put(type, computeServerStatus(type));
    }
    managerGoalState = computeManagerGoalState();

    for (Entry<TableId,LongAdder> e : runningCompactionsPerTable.entrySet()) {
      TableId tid = e.getKey();
      try {
        tableCompactions.add(new CompactionTableSummary(tid.canonical(),
            ctx.getQualifiedTableName(tid), e.getValue().sum()));
      } catch (TableNotFoundException e1) {
        LOG.warn("Error converting table id {} to table name, caught TableNotFoundException", tid);
      }
    }

    for (final ServerId.Type type : ServerId.Type.values()) {
      Set<ServerId> servers = getServers(type);
      switch (type) {
        case COMPACTOR:
          cacheServerProcessView(TableDataFactory.TableName.COMPACTORS, servers);
          break;
        case GARBAGE_COLLECTOR:
          cacheServerProcessView(TableDataFactory.TableName.GC_SUMMARY, servers);
          cacheServerProcessView(TableDataFactory.TableName.GC_FILES, servers);
          cacheServerProcessView(TableDataFactory.TableName.GC_WALS, servers);
          break;
        case MANAGER:
          cacheServerProcessView(TableDataFactory.TableName.MANAGERS, servers);
          cacheServerProcessView(TableDataFactory.TableName.MANAGER_FATE, servers);
          cacheServerProcessView(TableDataFactory.TableName.MANAGER_COMPACTIONS,
              getCoordinators(servers));
          TableData coordinatorQueues = createCompactionQueueSummary(getActiveServers(type));
          serverMetricsView.put(TableDataFactory.TableName.COORDINATOR_QUEUES,
              memoize(() -> coordinatorQueues));
          break;
        case SCAN_SERVER:
          cacheServerProcessView(TableDataFactory.TableName.SCAN_SERVERS, servers);
          break;
        case TABLET_SERVER:
          cacheServerProcessView(TableDataFactory.TableName.TABLET_SERVERS, servers);
          break;
        case MONITOR:
        default:
          break;
      }
    }
    try {
      this.instanceOverview.getNumNamespaces().set(ctx.namespaceOperations().list().size());
    } catch (AccumuloException | AccumuloSecurityException e1) {
      LOG.error("Error getting list of namespaces for Monitor overview", e1);
    }
    this.instanceOverview.getNumTables().set(this.tables.size());
    deploymentOverview = DeploymentOverview.fromSummary(deployment);
    computeAlertCounts();
    long fetchCycleFinish = System.currentTimeMillis();
    timing = new FetchCycleTimes((fetchCycleFinish - fetchCycleStart), fetchCycleFinish);
  }

  // not all managers may be coordinators, so select the subset that are
  private Set<ServerId> getCoordinators(Set<ServerId> servers) {
    Map<HostAndPort,ServerId> serversByHostPort = new HashMap<>();
    servers.forEach(
        sid -> serversByHostPort.put(HostAndPort.fromParts(sid.getHost(), sid.getPort()), sid));
    serversByHostPort.keySet()
        .retainAll(Set.copyOf(ctx.getCoordinatorLocations().sortedUniqueHost()));
    return Set.copyOf(serversByHostPort.values());
  }

  public Set<Scan> getActiveScans() {
    return this.activeScans;
  }

  public Set<String> getResourceGroups() {
    return this.resourceGroups;
  }

  public Set<ServerId> getProblemHosts() {
    return this.problemHosts;
  }

  public Set<ServerId> getManagers() {
    return this.managers;
  }

  public Status getServerStatus(ServerId.Type type) {
    return componentStatuses.get(type);
  }

  public Map<ServerId.Type,Status> getComponentStatuses() {
    return new EnumMap<>(componentStatuses);
  }

  public String getManagerGoalState() {
    return managerGoalState;
  }

  private Status computeServerStatus(ServerId.Type type) {
    Set<ServerId> servers = getServers(type);
    long problemHostCount =
        problemHosts.stream().filter(serverId -> serverId.getType() == type).count();
    int missingMetricCount = (int) servers.stream()
        .filter(serverId -> !TableDataFactory.hasMetricData(allMetrics.getIfPresent(serverId)))
        .count();
    return Status.buildStatus(servers.size(), problemHostCount, missingMetricCount, switch (type) {
      case MANAGER:
      case GARBAGE_COLLECTOR:
      case COMPACTOR:
      case SCAN_SERVER:
      case TABLET_SERVER:
        yield true;
      case MONITOR:
        yield false;
    });
  }

  private String computeManagerGoalState() {
    Integer goalState = managers.stream().map(allMetrics::getIfPresent)
        .map(response -> TableDataFactory.metricValuesByName(response)
            .get(Metric.MANAGER_GOAL_STATE.getName()))
        .filter(value -> value != null && !value.isEmpty())
        .map(value -> value.stream().map(SystemInformation::getMetricValue).filter(Objects::nonNull)
            .map(Number::intValue).min(Comparator.naturalOrder()).orElse(null))
        .filter(Objects::nonNull).min(Comparator.naturalOrder()).orElse(null);

    return switch (goalState == null ? -1 : goalState) {
      case 0 -> "CLEAN_STOP";
      case 1 -> "SAFE_MODE";
      case 2 -> "NORMAL";
      default -> null;
    };
  }

  private Set<ServerId> getServers(ServerId.Type type) {
    Set<ServerId> servers = new HashSet<>(getActiveServers(type));
    retainedProblemHosts.stream().filter(serverId -> serverId.getType() == type)
        .forEach(servers::add);
    return servers;
  }

  public Set<ServerId> getActiveServers(ServerId.Type type) {
    return switch (type) {
      case COMPACTOR -> getAll(compactors);
      case GARBAGE_COLLECTOR -> {
        final var gcServer = gc.get();
        yield gcServer == null ? Set.of() : Set.of(gcServer);
      }
      case MANAGER -> Set.copyOf(managers);
      case SCAN_SERVER -> getAll(sservers);
      case TABLET_SERVER -> getAll(tservers);
      case MONITOR -> Set.of();
    };
  }

  private static Set<ServerId> getAll(Map<String,Set<ServerId>> groupedServers) {
    return groupedServers.values().stream().flatMap(Set::stream).collect(HashSet::new, Set::add,
        Set::addAll);
  }

  public ServerId getGarbageCollector() {
    return this.gc.get();
  }

  public List<CompactionTableSummary> getRunningCompactionsPerTable() {
    return this.tableCompactions;
  }

  public Map<String,TimeOrderedRunningCompactionSet> getTopRunningCompactions() {
    return this.longRunningCompactionsByRg;
  }

  public Map<TableId,TableSummary> getTables() {
    return this.tables;
  }

  public List<TabletInformation> getTablets(TableId tableId) {
    return this.tablets.get(tableId);
  }

  public RecoveryInformation getRecoveryInformation() {
    return this.recoveries;
  }

  public DeploymentOverview getDeploymentView() {
    return this.deploymentOverview;
  }

  public Map<AlertPriority,Map<AlertCategory,Set<String>>> getAlerts() {
    return this.alerts;
  }

  public List<FateTransaction> getFateTransactions() {
    return this.fateTransactions;
  }

  public Map<AlertPriority,AtomicLong> getAlertCounts() {
    return this.alertCounts;
  }

  public FetchCycleTimes getCollectionTiming() {
    return this.timing;
  }

  public InstanceOverview getInstanceOverview() {
    return this.instanceOverview;
  }

  /**
   * Cache a ServersView for the given table and set of servers.
   */
  private void cacheServerProcessView(TableDataFactory.TableName table, Set<ServerId> servers) {
    serverMetricsView.put(table,
        memoize(() -> TableDataFactory.forTable(table, servers, allMetrics.asMap())));
  }

  public TableData getServerProcessView(TableDataFactory.TableName table) {
    Supplier<TableData> view = this.serverMetricsView.get(table);
    if (view != null) {
      return view.get();
    }
    return null;
  }

  public MetricResponse getServerMetricResponse(ServerId.Type type, String resourceGroup,
      String serverAddress) {
    HostAndPort address = HostAndPort.fromString(serverAddress);
    if (!address.hasPort()) {
      throw new IllegalArgumentException("Server address must be host:port");
    }
    return allMetrics.getIfPresent(new ServerId(type, ResourceGroupId.of(resourceGroup),
        address.getHost(), address.getPort()));
  }

  public static Number getMetricValue(FMetric metric) {
    if (metric.ivalue() != 0) {
      return metric.ivalue();
    }
    if (metric.lvalue() != 0L) {
      return metric.lvalue();
    }
    if (metric.dvalue() != 0.0d) {
      return metric.dvalue();
    }
    return 0;
  }
}
