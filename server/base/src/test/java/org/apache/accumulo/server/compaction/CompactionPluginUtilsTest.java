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
package org.apache.accumulo.server.compaction;

import static org.easymock.EasyMock.createMock;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.replay;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;
import java.util.Set;

import org.apache.accumulo.core.conf.ConfigurationCopy;
import org.apache.accumulo.core.conf.DefaultConfiguration;
import org.apache.accumulo.core.conf.Property;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.spi.compaction.CompactionDispatch;
import org.apache.accumulo.core.spi.compaction.CompactionDispatcher;
import org.apache.accumulo.core.spi.compaction.CompactionKind;
import org.apache.accumulo.core.spi.compaction.CompactionServiceId;
import org.apache.accumulo.core.spi.compaction.RatioBasedCompactionPlanner;
import org.apache.accumulo.core.util.cache.Caches;
import org.apache.accumulo.server.ServerContext;
import org.apache.accumulo.server.conf.TableConfiguration;
import org.junit.jupiter.api.Test;

public class CompactionPluginUtilsTest {

  private static final CompactionServiceId DEFAULT = CompactionServiceId.of("default");
  private static final CompactionServiceId CS1 = CompactionServiceId.of("cs1");

  @Test
  public void testResourceGroupsByService() throws Exception {
    var conf = new ConfigurationCopy(DefaultConfiguration.getInstance());
    String planner = Property.COMPACTION_SERVICE_PREFIX.getKey() + "cs1.planner";
    conf.set(planner, RatioBasedCompactionPlanner.class.getName());
    conf.set(planner + ".opts.groups", """
        [{"group":"small","maxSize":"32M"},{"group":"large"}]""");

    ServerContext context = createMock(ServerContext.class);
    expect(context.getConfiguration()).andReturn(conf).anyTimes();
    expect(context.getCaches()).andReturn(Caches.getInstance()).anyTimes();
    replay(context);

    assertEquals(Map.of(DEFAULT, Set.of("default"), CS1, Set.of("small", "large")),
        CompactionPluginUtils.getCompactionResourceGroupsByService(context));
    assertEquals(Set.of("default", "small", "large"),
        CompactionPluginUtils.getConfiguredCompactionResourceGroups(context));
  }

  @Test
  public void testCompactionServices() {
    TableId tableId = TableId.of("1");
    // use a different service for each kind of compaction
    CompactionDispatcher dispatcher = params -> CompactionDispatch.builder()
        .toService(params.getCompactionKind() == CompactionKind.USER ? CS1 : DEFAULT).build();

    TableConfiguration tableConf = createMock(TableConfiguration.class);
    expect(tableConf.getCompactionDispatcher()).andReturn(dispatcher).anyTimes();
    ServerContext context = createMock(ServerContext.class);
    expect(context.getConfiguration()).andReturn(DefaultConfiguration.getInstance()).anyTimes();
    expect(context.getCaches()).andReturn(Caches.getInstance()).anyTimes();
    expect(context.getTableConfiguration(tableId)).andReturn(tableConf).anyTimes();
    replay(tableConf, context);

    assertEquals(Set.of(DEFAULT, CS1),
        CompactionPluginUtils.getCompactionServices(context, tableId, Set.of(DEFAULT, CS1)));
  }
}
