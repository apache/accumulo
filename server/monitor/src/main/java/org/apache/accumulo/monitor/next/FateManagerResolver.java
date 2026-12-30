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

import org.apache.accumulo.core.fate.zookeeper.ZooUtil.LockID;
import org.apache.accumulo.core.lock.ServiceLockData;
import org.apache.accumulo.core.lock.ServiceLockData.ThriftService;
import org.apache.accumulo.core.zookeeper.ZcStat;
import org.apache.accumulo.core.zookeeper.ZooCache;

final class FateManagerResolver {
  private FateManagerResolver() {}

  static String resolve(LockID lock, ZooCache zoo) {
    if (lock == null) {
      return null;
    }
    ZcStat stat = new ZcStat();
    byte[] data = zoo.get(lock.path + "/" + lock.node, stat);
    // A reused or expired lock node must not be attributed to the old reservation.
    if (data == null || stat.getEphemeralOwner() != lock.eid) {
      return null;
    }
    return ServiceLockData.parse(data).map(info -> {
      String address = info.getAddressString(ThriftService.FATE_WORKER);
      return address != null ? address : info.getAddressString(ThriftService.FATE_CLIENT);
    }).orElse(null);
  }
}
