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
package org.apache.accumulo.core.fate;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import org.apache.accumulo.core.conf.ConfigurationCopy;
import org.apache.accumulo.core.conf.Property;
import org.junit.jupiter.api.Test;

public class FateThreadsConfigTest {
  @Test
  public void testStar() {
    ConfigurationCopy conf = new ConfigurationCopy();
    conf.set(Property.MANAGER_FATE_META_CONFIG, """
        {\
          'general': {'*': 1},\
          'commit': {'COMMIT_COMPACTION': 2},\
          'split': {'SYSTEM_SPLIT': 3}\
        }""");
    conf.set(Property.MANAGER_FATE_USER_CONFIG, """
        {\
          'general': {'*': 4},\
          'export': {'TABLE_EXPORT': 5},\
          'split': {'SYSTEM_SPLIT': 6}\
        }""");

    Map<Set<Fate.FateOperation>,Map.Entry<String,Integer>> metaExpected = new HashMap<>();
    metaExpected.put(EnumSet.of(Fate.FateOperation.COMMIT_COMPACTION),
        new SimpleImmutableEntry<>("commit", 2));
    metaExpected.put(EnumSet.of(Fate.FateOperation.SYSTEM_SPLIT),
        new SimpleImmutableEntry<>("split", 3));
    metaExpected.put(
        EnumSet.complementOf(
            EnumSet.of(Fate.FateOperation.COMMIT_COMPACTION, Fate.FateOperation.SYSTEM_SPLIT)),
        new SimpleImmutableEntry<>("general", 1));
    Map<Set<Fate.FateOperation>,Map.Entry<String,Integer>> metaConf =
        Fate.getPoolConfigurations(conf, FateInstanceType.META);
    assertEquals(metaExpected, metaConf);

    Map<Set<Fate.FateOperation>,Map.Entry<String,Integer>> userExpected = new HashMap<>();
    userExpected.put(EnumSet.of(Fate.FateOperation.TABLE_EXPORT),
        new SimpleImmutableEntry<>("export", 5));
    userExpected.put(EnumSet.of(Fate.FateOperation.SYSTEM_SPLIT),
        new SimpleImmutableEntry<>("split", 6));
    userExpected.put(
        EnumSet.complementOf(
            EnumSet.of(Fate.FateOperation.TABLE_EXPORT, Fate.FateOperation.SYSTEM_SPLIT)),
        new SimpleImmutableEntry<>("general", 4));
    Map<Set<Fate.FateOperation>,Map.Entry<String,Integer>> userConf =
        Fate.getPoolConfigurations(conf, FateInstanceType.USER);
    assertEquals(userExpected, userConf);
  }
}
