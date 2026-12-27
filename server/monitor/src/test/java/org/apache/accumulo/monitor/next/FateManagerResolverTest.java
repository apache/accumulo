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

import static org.easymock.EasyMock.anyObject;
import static org.easymock.EasyMock.createMock;
import static org.easymock.EasyMock.eq;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.getCurrentArgument;
import static org.easymock.EasyMock.replay;
import static org.easymock.EasyMock.verify;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.UUID;

import org.apache.accumulo.core.data.ResourceGroupId;
import org.apache.accumulo.core.fate.zookeeper.ZooUtil.LockID;
import org.apache.accumulo.core.lock.ServiceLockData;
import org.apache.accumulo.core.lock.ServiceLockData.ThriftService;
import org.apache.accumulo.core.zookeeper.ZcStat;
import org.apache.accumulo.core.zookeeper.ZooCache;
import org.junit.jupiter.api.Test;

public class FateManagerResolverTest {
  private final LockID lock = new LockID("/manager", "zlock-1", 42);

  private ZooCache cache(byte[] data, long owner) {
    ZooCache zoo = createMock(ZooCache.class);
    expect(zoo.get(eq("/manager/zlock-1"), anyObject(ZcStat.class))).andAnswer(() -> {
      ((ZcStat) getCurrentArgument(1)).setEphemeralOwner(owner);
      return data;
    });
    replay(zoo);
    return zoo;
  }

  @Test
  public void resolvesWorkerAndClientAddresses() {
    for (ThriftService service : new ThriftService[] {ThriftService.FATE_WORKER,
        ThriftService.FATE_CLIENT}) {
      byte[] data =
          new ServiceLockData(UUID.randomUUID(), "manager:1234", service, ResourceGroupId.DEFAULT)
              .serialize();
      ZooCache zoo = cache(data, 42);
      assertEquals("manager:1234", FateManagerResolver.resolve(lock, zoo));
      verify(zoo);
    }
  }

  @Test
  public void ignoresExpiredMissingAndNonManagerLocks() {
    byte[] data = new ServiceLockData(UUID.randomUUID(), "manager:1234", ThriftService.FATE_WORKER,
        ResourceGroupId.DEFAULT).serialize();
    ZooCache expired = cache(data, 43);
    assertNull(FateManagerResolver.resolve(lock, expired));
    verify(expired);
    ZooCache missing = cache(null, 0);
    assertNull(FateManagerResolver.resolve(lock, missing));
    verify(missing);
    ZooCache other = cache(new ServiceLockData(UUID.randomUUID(), "server:1234",
        ThriftService.TSERV, ResourceGroupId.DEFAULT).serialize(), 42);
    assertNull(FateManagerResolver.resolve(lock, other));
    verify(other);
    assertNull(FateManagerResolver.resolve(null, null));
  }
}
