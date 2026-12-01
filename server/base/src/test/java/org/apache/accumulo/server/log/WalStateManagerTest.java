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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.easymock.EasyMock.createMock;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.expectLastCall;
import static org.easymock.EasyMock.replay;
import static org.easymock.EasyMock.verify;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.UUID;

import org.apache.accumulo.core.fate.zookeeper.ZooReaderWriter;
import org.apache.accumulo.core.metadata.TServerInstance;
import org.apache.accumulo.core.tabletserver.log.LogEntry;
import org.apache.accumulo.core.zookeeper.ZooSession;
import org.apache.accumulo.server.ServerContext;
import org.apache.accumulo.server.log.WalStateManager.WalState;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonParser;

class WalStateManagerTest {

  @Test
  void parseDefaultProviderWalState() {
    String id = "11111111-1111-1111-1111-111111111111";
    String reference = "hdfs://nn/accumulo/wal/host+1234/" + id;
    var parsed = WalStateManager.parse(WalStateManager.serialize(WalState.CLOSED,
        LogEntry.fromPath(DfsWalProvider.PROVIDER_ID, reference)), UUID.fromString(id));
    assertEquals(WalState.CLOSED, parsed.state());
    assertEquals(DfsWalProvider.PROVIDER_ID, parsed.providerId());
    assertEquals(reference, parsed.reference());
    assertEquals(id, parsed.uniqueId().toString());
  }

  @Test
  void rejectLegacyWalState() {
    assertThrows(IllegalArgumentException.class,
        () -> WalStateManager.parse("CLOSED,hdfs://nn/accumulo/wal/host+1234/id".getBytes(UTF_8)));
  }

  @Test
  void getWalsInUsePreservesProviderId() throws Exception {
    ServerContext context = createMock(ServerContext.class);
    ZooSession session = createMock(ZooSession.class);
    ZooReaderWriter zoo = createMock(ZooReaderWriter.class);
    TServerInstance server = new TServerInstance("localhost:1234[SESSION]");
    String serverPath = WalStateManager.ZWALS + "/" + server;
    String reference = "customfs://nn/accumulo/wal/11111111-1111-1111-1111-111111111111";

    expect(context.getZooSession()).andReturn(session);
    expect(session.asReaderWriter()).andReturn(zoo);
    expect(zoo.exists(WalStateManager.ZWALS)).andReturn(true);
    zoo.sync(serverPath);
    expectLastCall();
    expect(zoo.getChildren(serverPath)).andReturn(List.of("11111111-1111-1111-1111-111111111111"));
    expect(zoo.getData(serverPath + "/11111111-1111-1111-1111-111111111111")).andReturn(
        WalStateManager.serialize(WalState.CLOSED, LogEntry.fromPath("custom", reference)));

    replay(context, session, zoo);
    WalStateManager manager = new WalStateManager(context);
    var wal = manager.getWalsInUse(server).get(0);
    assertEquals(LogEntry.fromPath("custom", reference, server.getHostAndPort()), wal);
    assertEquals(server.getHostAndPort(), wal.getTServerAddress());
    verify(context, session, zoo);
  }

  @Test
  void parseWalStateWithOpaqueReference() {
    UUID id = UUID.randomUUID();
    String reference = "custom://wal/log?id=" + id + "&part=a/b,c|d\"\\\n☃";
    byte[] data = WalStateManager.serialize(WalState.UNREFERENCED,
        LogEntry.fromReference("example.custom", reference, id));
    assertFalse(JsonParser.parseString(new String(data, UTF_8)).getAsJsonObject().has("version"));
    var parsed = WalStateManager.parse(data, id);
    assertEquals(WalState.UNREFERENCED, parsed.state());
    assertEquals("example.custom", parsed.providerId());
    assertEquals(reference, parsed.reference());
    assertEquals(id, parsed.uniqueId());
    assertThrows(IllegalArgumentException.class,
        () -> WalStateManager.parse(data, UUID.randomUUID()));
  }

  @Test
  void rejectMalformedMarkers() {
    UUID id = UUID.randomUUID();
    String json = new String(WalStateManager.serialize(WalState.CLOSED,
        LogEntry.fromPath(DfsWalProvider.PROVIDER_ID, "hdfs://nn/wal/host+1234/" + id)), UTF_8);
    for (String invalid : List.of("{", "null", "{}", json.replace("CLOSED", "UNKNOWN"),
        json.replace("\"uuid\":\"" + id, "\"uuid\":\"" + UUID.randomUUID()))) {
      assertThrows(IllegalArgumentException.class,
          () -> WalStateManager.parse(invalid.getBytes(UTF_8)));
    }
  }
}
