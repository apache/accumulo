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
package org.apache.accumulo.core.rpc.clients;

import static org.apache.accumulo.core.util.LazySingletons.RANDOM;

import java.net.UnknownHostException;
import java.util.ArrayList;

import org.apache.accumulo.core.clientImpl.ClientContext;
import org.apache.accumulo.core.lock.ServiceLockPaths;
import org.apache.accumulo.core.manager.thrift.AssistantManagerService.Client;
import org.apache.accumulo.core.rpc.ThriftUtil;
import org.apache.thrift.transport.TTransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.net.HostAndPort;

public class AssistantManagerClient extends AbstractManagerClient<Client> {
  AssistantManagerClient(String serviceName) {
    super(serviceName, new Client.Factory());
  }

  private static final Logger log = LoggerFactory.getLogger(AssistantManagerClient.class);

  @Override
  public Client getConnection(ClientContext context) {
    var assistants = new ArrayList<>(context.getServerPaths()
        .getAssistantManagers(ServiceLockPaths.AddressSelector.all(), true));
    if (assistants.isEmpty()) {
      return null;
    }

    var server =
        HostAndPort.fromString(assistants.get(RANDOM.get().nextInt(assistants.size())).getServer());

    try {
      // Manager requests can take a long time: don't ever time out

      return ThriftUtil.getClientNoTimeout(this, server, context);
    } catch (TTransportException tte) {
      Throwable cause = tte.getCause();
      if (cause instanceof UnknownHostException) {
        // do not expect to recover from this
        throw new IllegalStateException(tte);
      }
      log.debug("Failed to connect to assistant manager=" + server + ", will retry... ", tte);
      return null;
    }
  }

  @Override
  protected Logger getLogger() {
    return log;
  }
}
