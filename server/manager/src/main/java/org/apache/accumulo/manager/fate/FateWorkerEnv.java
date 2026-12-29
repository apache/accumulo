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
package org.apache.accumulo.manager.fate;

import static org.apache.accumulo.core.util.threads.ThreadPoolNames.FILE_RENAME_POOL;

import java.time.Duration;
import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.accumulo.core.client.AccumuloException;
import org.apache.accumulo.core.client.AccumuloSecurityException;
import org.apache.accumulo.core.conf.Property;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.accumulo.core.lock.ServiceLock;
import org.apache.accumulo.core.metadata.TServerInstance;
import org.apache.accumulo.core.metadata.schema.Ample;
import org.apache.accumulo.core.rpc.ThriftUtil;
import org.apache.accumulo.core.rpc.clients.ThriftClientTypes;
import org.apache.accumulo.core.trace.TraceUtil;
import org.apache.accumulo.core.util.threads.ThreadPools;
import org.apache.accumulo.core.util.threads.Threads;
import org.apache.accumulo.core.util.time.SteadyTime;
import org.apache.accumulo.manager.EventCoordinator;
import org.apache.accumulo.manager.EventPublisher;
import org.apache.accumulo.manager.EventQueue;
import org.apache.accumulo.manager.split.FileRangeCache;
import org.apache.accumulo.manager.tableOps.FateEnv;
import org.apache.accumulo.server.ServerContext;
import org.apache.accumulo.server.fs.VolumeManager;
import org.apache.accumulo.server.manager.LiveTServerSet;
import org.apache.accumulo.server.tables.TableManager;
import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.base.Preconditions;

public class FateWorkerEnv implements FateEnv {

  private static final Logger log = LoggerFactory.getLogger(FateWorkerEnv.class);
  private static final Duration EVENT_POLL_TIMEOUT = Duration.ofMillis(100);

  private final ServerContext ctx;
  private final ExecutorService refreshPool;
  private final ExecutorService renamePool;
  private final AtomicReference<ServiceLock> serviceLock = new AtomicReference<>();
  private final FileRangeCache fileRangeCache;
  private final EventHandler eventHandler;
  private final LiveTServerSet liveTServerSet;

  private final EventQueue queue = new EventQueue();
  private final AtomicBoolean stopped = new AtomicBoolean(false);
  private final Thread eventSendThread;

  public void stop() {
    stopped.set(true);
    try {
      eventSendThread.join();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  public void setLock(ServiceLock lock) {
    Preconditions.checkState(this.serviceLock.compareAndSet(null, lock));
  }

  private class EventSender implements Runnable {
    @Override
    public void run() {
      while (!stopped.get()) {
        try {
          var events = queue.poll(EVENT_POLL_TIMEOUT);
          if (events.isEmpty()) {
            continue;
          }

          var tEvents = events.stream().map(EventCoordinator.Event::toThrift).toList();

          var client = ThriftClientTypes.MANAGER.getConnection(ctx);
          try {
            if (client != null) {
              client.processEvents(TraceUtil.traceInfo(), ctx.rpcCreds(), tEvents);
            }
          } catch (TException e) {
            log.warn("Failed to send events to primary manager", e);
          } finally {
            if (client != null) {
              ThriftUtil.close(client, ctx);
            }
          }

        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
    }
  }

  private class EventHandler implements EventPublisher {

    @Override
    public void event(String msg, Object... args) {
      log.info(String.format(msg, args));
      queue.add(new EventCoordinator.Event());
    }

    @Override
    public void event(Ample.DataLevel level, String msg, Object... args) {
      log.info(String.format(msg, args));
      queue.add(new EventCoordinator.Event(level));
    }

    @Override
    public void event(TableId tableId, String msg, Object... args) {
      log.info(String.format(msg, args));
      queue.add(new EventCoordinator.Event(tableId));
    }

    @Override
    public void event(KeyExtent extent, String msg, Object... args) {
      log.debug(String.format(msg, args));
      queue.add(new EventCoordinator.Event(extent));
    }

    @Override
    public void event(Collection<KeyExtent> extents, String msg, Object... args) {
      if (!extents.isEmpty()) {
        log.debug(String.format(msg, args));
        extents.forEach(extent -> queue.add(new EventCoordinator.Event(extent)));
      }
    }
  }

  FateWorkerEnv(ServerContext ctx, LiveTServerSet liveTserverSet) {
    this.ctx = ctx;
    this.refreshPool = ThreadPools.getServerThreadPools().getPoolBuilder("Tablet refresh ")
        .numCoreThreads(
            ctx.getConfiguration().getThreadCount(Property.MANAGER_TABLET_REFRESH_MINTHREADS))
        .numMaxThreads(
            ctx.getConfiguration().getThreadCount(Property.MANAGER_TABLET_REFRESH_MAXTHREADS))
        .build();
    int poolSize = ctx.getConfiguration().getThreadCount(Property.MANAGER_RENAME_THREADS);
    this.renamePool = ThreadPools.getServerThreadPools().getPoolBuilder(FILE_RENAME_POOL.poolName)
        .numCoreThreads(poolSize).build();
    this.fileRangeCache = new FileRangeCache(ctx);
    this.eventHandler = new EventHandler();
    this.liveTServerSet = liveTserverSet;

    eventSendThread = Threads.createCriticalThread("Fate Worker Event Sender", new EventSender());
    eventSendThread.start();
  }

  @Override
  public ServerContext getContext() {
    return ctx;
  }

  @Override
  public EventPublisher getEventPublisher() {
    return eventHandler;
  }

  @Override
  public Set<TServerInstance> onlineTabletServers() {
    return liveTServerSet.getSnapshot().getTservers();
  }

  @Override
  public TableManager getTableManager() {
    return ctx.getTableManager();
  }

  @Override
  public VolumeManager getVolumeManager() {
    return ctx.getVolumeManager();
  }

  @Override
  public ServiceLock getServiceLock() {
    return serviceLock.get();
  }

  @Override
  public SteadyTime getSteadyTime() {
    try {
      return SteadyTime.from(ctx.instanceOperations().getManagerTime());
    } catch (AccumuloException | AccumuloSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  public ExecutorService getTabletRefreshThreadPool() {
    return refreshPool;
  }

  @Override
  public FileRangeCache getFileRangeCache() {
    return fileRangeCache;
  }

  @Override
  public ExecutorService getRenamePool() {
    return renamePool;
  }
}
