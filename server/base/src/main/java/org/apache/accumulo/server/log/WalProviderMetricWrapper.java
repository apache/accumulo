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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.accumulo.core.client.Durability;
import org.apache.accumulo.core.spi.wal.WalProvider;

public class WalProviderMetricWrapper implements WalProvider {

  public interface Metrics {

    /**
     * @return number of calls to {@code WalProvider#create(UUID)} for the life of this provider
     *         instance
     */
    long creates();

    /**
     * @return number of calls to {@code WalProvider#open(String)} for the life of this provider
     *         instance
     */
    long opens();

    /**
     * @return number of calls to {@code WalProvider#prepareForRecovery(String)} for the life of
     *         this provider instance
     */
    long prepareForRecoveries();

    /**
     * @return number of calls to {@code WalProvider.Writer#sync(Durability)} for the life of this
     *         provider instance
     */
    long syncs();
  }

  private final WalProvider provider;
  private final AtomicLong creates = new AtomicLong(0);
  private final AtomicLong opens = new AtomicLong(0);
  private final AtomicLong prepares = new AtomicLong(0);
  private final AtomicLong syncs = new AtomicLong(0);

  WalProviderMetricWrapper(WalProvider provider) {
    this.provider = provider;
  }

  public Metrics getMetrics() {
    return new Metrics() {
      @Override
      public long creates() {
        return creates.get();
      }

      @Override
      public long opens() {
        return opens.get();
      }

      @Override
      public long prepareForRecoveries() {
        return prepares.get();
      }

      @Override
      public long syncs() {
        return syncs.get();
      }
    };
  }

  @Override
  public String getId() {
    return provider.getId();
  }

  @Override
  public void init(InitParameters params) {
    provider.init(params);
  }

  @Override
  public Duration prepareForRecovery(String reference) throws IOException {
    prepares.incrementAndGet();
    return provider.prepareForRecovery(reference);
  }

  @Override
  public Writer create(UUID id) throws IOException {
    creates.incrementAndGet();
    Writer writer = provider.create(id);
    return new Writer() {

      @Override
      public String getReference() {
        return writer.getReference();
      }

      @Override
      public OutputStream getOutputStream() {
        return writer.getOutputStream();
      }

      @Override
      public void sync(Durability durability) throws IOException {
        syncs.incrementAndGet();
        writer.sync(durability);
      }

      @Override
      public long getLength() throws IOException {
        return writer.getLength();
      }

      @Override
      public boolean isHealthy() throws IOException {
        return writer.isHealthy();
      }

      @Override
      public String getDiagnostics() throws IOException {
        return writer.getDiagnostics();
      }

      @Override
      public void close() throws IOException {
        writer.close();
      }
    };
  }

  @Override
  public InputStream open(String reference) throws IOException {
    opens.incrementAndGet();
    return provider.open(reference);
  }

  @Override
  public boolean exists(String reference) throws IOException {
    return provider.exists(reference);
  }

  @Override
  public void delete(String reference) throws IOException {
    provider.delete(reference);
  }

}
