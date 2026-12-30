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
package org.apache.accumulo.core.spi.compaction;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.spi.common.ServiceEnvironment;
import org.junit.jupiter.api.Test;

public class SimpleCompactionDispatcherTest {

  @Test
  public void testPossibleDispatches() {
    assertEquals(Set.of("default"), possibleServices(Map.of()));
    // includes services that are only used with a hint
    assertEquals(Set.of("cs9", "cs4", "cs2"), possibleServices(
        Map.of("service", "cs9", "service.system", "cs4", "service.user.urgent", "cs2")));
  }

  private static Set<String> possibleServices(Map<String,String> options) {
    var dispatcher = new SimpleCompactionDispatcher();
    dispatcher.init(new CompactionDispatcher.InitParameters() {
      @Override
      public Map<String,String> getOptions() {
        return options;
      }

      @Override
      public TableId getTableId() {
        return TableId.of("1");
      }

      @Override
      public ServiceEnvironment getServiceEnv() {
        return null;
      }
    });
    return dispatcher.possibleDispatches().stream().map(d -> d.getService().canonical())
        .collect(Collectors.toSet());
  }
}
