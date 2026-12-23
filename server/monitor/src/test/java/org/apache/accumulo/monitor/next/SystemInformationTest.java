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

import static org.easymock.EasyMock.createMock;
import static org.easymock.EasyMock.createNiceMock;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.replay;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.accumulo.core.client.admin.TabletAvailability;
import org.apache.accumulo.core.client.admin.TabletInformation;
import org.apache.accumulo.core.conf.DefaultConfiguration;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.metadata.TabletState;
import org.apache.accumulo.monitor.next.SystemInformation.TabletServerSummary;
import org.apache.accumulo.server.ServerContext;
import org.junit.jupiter.api.Test;

public class SystemInformationTest {

  private static SystemInformation newSystemInformation() {
    ServerContext context = createMock(ServerContext.class);
    expect(context.getConfiguration()).andReturn(DefaultConfiguration.getInstance()).anyTimes();
    replay(context);
    return new SystemInformation(null, context);
  }

  private static TabletInformation tablet(String location) {
    TabletInformation info = createNiceMock(TabletInformation.class);
    expect(info.getLocation()).andReturn(Optional.ofNullable(location)).anyTimes();
    expect(info.getTabletAvailability()).andReturn(TabletAvailability.ONDEMAND).anyTimes();
    expect(info.getTabletState()).andReturn(TabletState.HOSTED.name()).anyTimes();
    expect(info.getEstimatedEntries()).andReturn(10L).anyTimes();
    expect(info.getEstimatedSize()).andReturn(100L).anyTimes();
    expect(info.getNumFiles()).andReturn(2).anyTimes();
    replay(info);
    return info;
  }

  @Test
  public void testTabletsAreNotRetained() throws Exception {
    SystemInformation summary = newSystemInformation();
    TableId tableId = TableId.of("1");

    summary.processTabletInformation(tableId, "t1", tablet("CURRENT:host1:9997"));

    for (Field field : SystemInformation.class.getDeclaredFields()) {
      if (!Modifier.isStatic(field.getModifiers())) {
        field.setAccessible(true);
        assertFalse(holdsTablets(field.get(summary)), field.getName() + " retains tablets");
      }
    }
  }

  @Test
  public void testTabletServerRollupsPerTable() {
    SystemInformation summary = newSystemInformation();
    TableId first = TableId.of("1");
    TableId second = TableId.of("2");

    summary.processTabletInformation(first, "t1", tablet("CURRENT:host1:9997"));
    summary.processTabletInformation(first, "t1", tablet("FUTURE:host1:9997"));
    summary.processTabletInformation(first, "t1", tablet("CURRENT:host2:9997"));
    summary.processTabletInformation(first, "t1", tablet(null));
    summary.processTabletInformation(second, "t2", tablet("CURRENT:host1:9997"));

    var rollups = byTabletServer(summary, first);
    assertEquals(Set.of("host1:9997", "host2:9997", "UNASSIGNED"), rollups.keySet());
    var host1 = rollups.get("host1:9997");
    assertEquals(2, host1.getTabletCount());
    assertEquals(20, host1.getEstimatedEntries());
    assertEquals(200, host1.getEstimatedSize());
    assertEquals(4, host1.getNumFiles());
    assertEquals(0, host1.getNumWalLogs());
    assertEquals(1, rollups.get("host2:9997").getTabletCount());
    assertEquals(1, rollups.get("UNASSIGNED").getTabletCount());
    assertEquals(1, byTabletServer(summary, second).get("host1:9997").getTabletCount());
    assertNull(summary.getTabletServerSummaries(TableId.of("3")));

    summary.clear();
    assertNull(summary.getTabletServerSummaries(first));
  }

  private static Map<String,TabletServerSummary> byTabletServer(SystemInformation summary,
      TableId tableId) {
    return summary.getTabletServerSummaries(tableId).stream()
        .collect(Collectors.toMap(TabletServerSummary::getTabletServer, Function.identity()));
  }

  private static boolean holdsTablets(Object value) {
    if (value instanceof Map<?,?> map) {
      return map.values().stream().anyMatch(SystemInformationTest::holdsTablets);
    }
    if (value instanceof Iterable<?> iterable) {
      for (Object element : iterable) {
        if (holdsTablets(element)) {
          return true;
        }
      }
    }
    return value instanceof TabletInformation;
  }
}
