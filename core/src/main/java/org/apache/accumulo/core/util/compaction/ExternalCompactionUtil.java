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
package org.apache.accumulo.core.util.compaction;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.accumulo.core.metadata.schema.TabletMetadata.ColumnType.ECOMP;
import static org.apache.accumulo.core.util.threads.ThreadPoolNames.COMPACTION_COORDINATOR_COMPACTOR_WAKE_POOL;
import static org.apache.accumulo.core.util.threads.ThreadPoolNames.COMPACTOR_RUNNING_COMPACTIONS_POOL;
import static org.apache.accumulo.core.util.threads.ThreadPoolNames.COMPACTOR_RUNNING_COMPACTION_IDS_POOL;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Predicate;

import org.apache.accumulo.core.client.admin.servers.ServerId;
import org.apache.accumulo.core.clientImpl.ClientContext;
import org.apache.accumulo.core.clientImpl.thrift.ThriftSecurityException;
import org.apache.accumulo.core.compaction.thrift.CompactionCoordinatorService;
import org.apache.accumulo.core.compaction.thrift.CompactorService;
import org.apache.accumulo.core.compaction.thrift.TExternalCompaction;
import org.apache.accumulo.core.data.ResourceGroupId;
import org.apache.accumulo.core.lock.ServiceLock;
import org.apache.accumulo.core.lock.ServiceLockData.ThriftService;
import org.apache.accumulo.core.lock.ServiceLockPaths.AddressSelector;
import org.apache.accumulo.core.lock.ServiceLockPaths.ResourceGroupPredicate;
import org.apache.accumulo.core.lock.ServiceLockPaths.ServiceLockPath;
import org.apache.accumulo.core.metadata.schema.Ample;
import org.apache.accumulo.core.metadata.schema.CompactionMetadata;
import org.apache.accumulo.core.metadata.schema.ExternalCompactionId;
import org.apache.accumulo.core.rpc.RpcFuture;
import org.apache.accumulo.core.rpc.ThriftUtil;
import org.apache.accumulo.core.rpc.clients.ThriftClientTypes;
import org.apache.accumulo.core.tabletserver.thrift.ActiveCompaction;
import org.apache.accumulo.core.trace.TraceUtil;
import org.apache.accumulo.core.util.Timer;
import org.apache.accumulo.core.util.threads.ThreadPools;
import org.apache.accumulo.core.zookeeper.ZcStat;
import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.net.HostAndPort;

public class ExternalCompactionUtil {

  private static final Logger LOG = LoggerFactory.getLogger(ExternalCompactionUtil.class);

  /**
   *
   * @return Optional HostAndPort of Coordinator node if found
   */
  public static Optional<HostAndPort> findCompactionCoordinator(ClientContext context) {
    final ServiceLockPath slp = context.getServerPaths().createManagerPath();
    if (slp == null) {
      return Optional.empty();
    }
    return ServiceLock.getLockData(context.getZooCache(), slp, new ZcStat())
        .map(sld -> sld.getAddress(ThriftService.COORDINATOR));
  }

  /**
   * @param context client context
   * @return CompactionCoordinator Thrift client, user has the responsibility to call
   *         {@code ThriftUtil.returnClient(coordinatorClient, context);}
   */
  public static CompactionCoordinatorService.Client getCoordinatorClient(ClientContext context) {
    var coordinatorHost = ExternalCompactionUtil.findCompactionCoordinator(context);
    if (coordinatorHost.isEmpty()) {
      throw new IllegalStateException("Unable to find coordinator. Check that it is running.");
    }
    HostAndPort address = coordinatorHost.orElseThrow();
    CompactionCoordinatorService.Client coordinatorClient;
    try {
      coordinatorClient = ThriftUtil.getClient(ThriftClientTypes.COORDINATOR, address, context);
    } catch (TTransportException e) {
      throw new IllegalStateException("Unable to get Compaction coordinator at " + address, e);
    }
    return coordinatorClient;
  }

  /**
   * @return map of group names to compactor addresses
   */
  public static Map<String,Set<HostAndPort>> getCompactorAddrs(ClientContext context) {
    final Map<String,Set<HostAndPort>> groupsAndAddresses = new HashMap<>();
    context.getServerPaths().getCompactor(ResourceGroupPredicate.ANY, AddressSelector.all(), true)
        .forEach(slp -> {
          groupsAndAddresses
              .computeIfAbsent(slp.getResourceGroup().canonical(), (k) -> new HashSet<>())
              .add(HostAndPort.fromString(slp.getServer()));
        });
    return groupsAndAddresses;
  }

  /**
   * Get addresses for compactors in the specified group
   *
   * @param context client
   * @param group resource group
   * @return set of addresses
   */
  public static Set<HostAndPort> getCompactorAddrs(ClientContext context, ResourceGroupId group) {
    Set<HostAndPort> addrs = new HashSet<>();
    context.getServerPaths()
        .getCompactor(ResourceGroupPredicate.exact(group), AddressSelector.all(), true)
        .forEach(slp -> {
          addrs.add(HostAndPort.fromString(slp.getServer()));
        });
    return addrs;
  }

  /**
   *
   * @param compactor compactor address
   * @param context client context
   * @return list of active compaction
   * @throws ThriftSecurityException tserver permission error
   */
  public static List<ActiveCompaction> getActiveCompaction(HostAndPort compactor,
      ClientContext context) throws ThriftSecurityException {
    CompactorService.Client client = null;
    try {
      client = ThriftUtil.getClient(ThriftClientTypes.COMPACTOR, compactor, context);
      return client.getActiveCompactions(TraceUtil.traceInfo(), context.rpcCreds());
    } catch (ThriftSecurityException e) {
      throw e;
    } catch (TException e) {
      LOG.debug("Failed to contact compactor {}", compactor, e);
    } finally {
      ThriftUtil.returnClient(client, context);
    }
    return List.of();
  }

  /**
   * Get the compaction currently running on the Compactor
   *
   * @param compactorAddr compactor address
   * @param context context
   * @return external compaction job or null if none running
   */
  public static TExternalCompaction getRunningCompaction(HostAndPort compactorAddr,
      ClientContext context) throws TException {

    CompactorService.Client client = null;
    try {
      client = ThriftUtil.getClient(ThriftClientTypes.COMPACTOR, compactorAddr, context);
      TExternalCompaction current =
          client.getRunningCompaction(TraceUtil.traceInfo(), context.rpcCreds());
      if (current.getJob() != null && current.getJob().getExternalCompactionId() != null) {
        LOG.debug("Compactor {} is running {}", compactorAddr,
            current.getJob().getExternalCompactionId());
        return current;
      }
    } catch (TException e) {
      LOG.debug("Failed to contact compactor {}", compactorAddr, e);
      throw e;
    } finally {
      ThriftUtil.returnClient(client, context);
    }
    return null;
  }

  private static ExternalCompactionId getRunningCompactionId(HostAndPort compactorAddr,
      ClientContext context, Set<HostAndPort> unresponsive) {
    CompactorService.Client client = null;
    try {
      client = ThriftUtil.getClient(ThriftClientTypes.COMPACTOR, compactorAddr, context);
      String secid = client.getRunningCompactionId(TraceUtil.traceInfo(), context.rpcCreds());
      if (!secid.isEmpty()) {
        return ExternalCompactionId.of(secid);
      }
    } catch (TException e) {
      LOG.debug("Failed to contact compactor {}", compactorAddr, e);
      unresponsive.add(compactorAddr);
    } finally {
      ThriftUtil.returnClient(client, context);
    }
    return null;
  }

  /**
   * This method returns information from the Compactors about the job that is currently running.
   * This method will use a thread pool with 16 threads to query the Compactors.
   *
   * @param context server context
   * @param consumer object that will accept TExternalCompaction objects
   */
  public static void getCompactionsRunningOnCompactors(ClientContext context,
      Consumer<TExternalCompaction> consumer) throws InterruptedException {
    final ExecutorService executor = ThreadPools.getServerThreadPools()
        .getPoolBuilder(COMPACTOR_RUNNING_COMPACTIONS_POOL).numCoreThreads(16).build();
    try {
      getCompactionsRunningOnCompactors(context, executor, consumer);
    } finally {
      executor.shutdownNow();
    }
  }

  public static List<ServerId> getCompactionsRunningOnCompactors(ClientContext context,
      ExecutorService executor, Consumer<TExternalCompaction> consumer)
      throws InterruptedException {
    return getCompactionsRunningOnCompactors(context, executor, rg -> true, consumer);
  }

  /**
   * This method returns information from the Compactors about the job that is currently running.
   *
   * @param context server context
   * @param executor thread pool executor to use for querying Compactors
   * @param consumer object that will accept TExternalCompaction objects
   * @return list of compactor addresses where RPC failed
   */
  public static List<ServerId> getCompactionsRunningOnCompactors(ClientContext context,
      ExecutorService executor, Predicate<ResourceGroupId> rgPredicate,
      Consumer<TExternalCompaction> consumer) throws InterruptedException {

    final List<ServerId> failures = new ArrayList<>();
    final Set<ServerId> compactors = context.instanceOperations()
        .getServers(ServerId.Type.COMPACTOR, rgPredicate, (host, port) -> true);
    final List<RpcFuture<TExternalCompaction>> rcFutures = new ArrayList<>(compactors.size());

    try {
      compactors.forEach(s -> {
        final HostAndPort address = HostAndPort.fromParts(s.getHost(), s.getPort());
        Future<TExternalCompaction> future =
            executor.submit(() -> getRunningCompaction(address, context));
        rcFutures.add(new RpcFuture<TExternalCompaction>(future, s));
      });

      while (!rcFutures.isEmpty()) {
        var futureIter = rcFutures.iterator();
        while (futureIter.hasNext()) {
          var future = futureIter.next();
          if (future.isDone()) {
            try {
              TExternalCompaction tec = future.get();
              if (tec != null && tec.getJob() != null
                  && tec.getJob().getExternalCompactionId() != null) {
                consumer.accept(tec);
              }
            } catch (ExecutionException e) {
              LOG.error("Error getting compaction from compactor: " + future.getServer(), e);
              failures.add(future.getServer());
            } finally {
              futureIter.remove();
            }
          }
        }
        Thread.sleep(100);
      }
      return failures;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      // If this thread is interrupted, cancel all remaining tasks
      var futureIter = rcFutures.iterator();
      while (futureIter.hasNext()) {
        var future = futureIter.next();
        future.cancel(true);
      }
      rcFutures.clear();
      throw e;
    }
  }

  public record CompactorsRunningSet(Set<ExternalCompactionId> running,
      Set<HostAndPort> unresponsive) {
  }

  public static CompactorsRunningSet getCompactionIdsRunningOnCompactors(ClientContext context) {
    final ExecutorService executor = ThreadPools.getServerThreadPools()
        .getPoolBuilder(COMPACTOR_RUNNING_COMPACTION_IDS_POOL).numCoreThreads(16).build();

    Set<HostAndPort> unresponsive = Collections.synchronizedSet(new HashSet<>());
    Set<ServiceLockPath> compactors = context.getServerPaths()
        .getCompactor(ResourceGroupPredicate.ANY, AddressSelector.all(), true);
    List<Future<ExternalCompactionId>> futures = new ArrayList<>(compactors.size());
    compactors.forEach(slp -> {
      final HostAndPort hp = HostAndPort.fromString(slp.getServer());
      futures.add(executor.submit(() -> getRunningCompactionId(hp, context, unresponsive)));
    });
    executor.shutdown();

    HashSet<ExternalCompactionId> runningIds = new HashSet<>(compactors.size() / 4);

    futures.forEach(future -> {
      try {
        ExternalCompactionId ceid = future.get();
        if (ceid != null) {
          runningIds.add(ceid);
        }
      } catch (InterruptedException | ExecutionException e) {
        if (e instanceof InterruptedException) {
          Thread.currentThread().interrupt();
        }
        throw new IllegalStateException(e);
      }
    });

    return new CompactorsRunningSet(runningIds, unresponsive);
  }

  public static int countCompactors(ResourceGroupId group, ClientContext context) {
    var start = Timer.startNew();
    int count = getCompactorAddrs(context, group).size();
    long elapsed = start.elapsed(MILLISECONDS);
    if (elapsed > 100) {
      LOG.debug("Took {} ms to count {} compactors for {}", elapsed, count, group);
    } else {
      LOG.trace("Took {} ms to count {} compactors for {}", elapsed, count, group);
    }
    return count;
  }

  public static void cancelCompaction(ClientContext context, HostAndPort compactorAddr,
      String ecid) {
    CompactorService.Client client = null;
    try {
      client = ThriftUtil.getClient(ThriftClientTypes.COMPACTOR, compactorAddr, context);
      client.cancel(TraceUtil.traceInfo(), context.rpcCreds(), ecid);
    } catch (TException e) {
      LOG.debug("Failed to cancel compactor {} for {}", compactorAddr, ecid, e);
    } finally {
      ThriftUtil.returnClient(client, context);
    }
  }

  public static Optional<HostAndPort> findCompactorRunningCompaction(ClientContext context,
      ExternalCompactionId ecid) {
    for (var level : Ample.DataLevel.values()) {
      var compactor = findCompactorRunningCompaction(context, level, ecid);
      if (compactor.isPresent()) {
        return compactor;
      }
    }

    return Optional.empty();
  }

  private static Optional<HostAndPort> findCompactorRunningCompaction(ClientContext context,
      Ample.DataLevel level, ExternalCompactionId ecid) {
    try (var tablets = context.getAmple().readTablets().forLevel(level).fetch(ECOMP).build()) {
      Optional<Map.Entry<ExternalCompactionId,CompactionMetadata>> ecomp =
          tablets.stream().flatMap(tm -> tm.getExternalCompactions().entrySet().stream())
              .filter(e -> e.getKey().equals(ecid)).findFirst();
      return ecomp.map(entry -> HostAndPort.fromString(entry.getValue().getCompactorId()));
    } catch (Exception e) {
      throw new IllegalStateException("Exception calling cancel compaction for " + ecid, e);
    }
  }

  public static void wakeCompactors(ClientContext context, List<HostAndPort> compactors,
      int threads) {
    final ExecutorService executor = ThreadPools.getServerThreadPools()
        .getPoolBuilder(COMPACTION_COORDINATOR_COMPACTOR_WAKE_POOL).numCoreThreads(threads).build();
    List<Future<?>> futures = new ArrayList<>(compactors.size());
    compactors.forEach(c -> {
      futures.add(executor.submit(() -> {
        CompactorService.Client client = null;
        try {
          client = ThriftUtil.getClient(ThriftClientTypes.COMPACTOR, c, context);
          client.wake(TraceUtil.traceInfo(), context.rpcCreds());
        } catch (TException e) {
          LOG.debug("Failed to wake compactor {}", c, e);
        } finally {
          ThriftUtil.returnClient(client, context);
        }
      }));
    });
    executor.shutdown();
    AtomicLong success = new AtomicLong();
    AtomicLong failure = new AtomicLong();
    futures.forEach(f -> {
      try {
        f.get();
        success.incrementAndGet();
      } catch (InterruptedException | ExecutionException | CancellationException e) {
        failure.incrementAndGet();
      }
    });
    LOG.info("Attempted to wake {} compactors, succeeded: {}, failed: {}", compactors.size(),
        success.get(), failure.get());
  }
}
