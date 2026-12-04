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
package org.apache.accumulo.core.tabletserver.log;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.UUID;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.metadata.schema.MetadataSchema.TabletsSection.LogColumnFamily;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonParser;

public class LogEntryTest {

  private static final String PROVIDER_ID = "example";
  private static final String REFERENCE = "memwal:log?key=a/b,c|d";
  private final UUID walId = UUID.randomUUID();

  @Test
  public void testColumnFamily() {
    assertEquals(new Text("log"), LogColumnFamily.NAME);
  }

  @Test
  public void testOpaqueReferenceRoundTrip() {
    var logEntry = LogEntry.fromReference(PROVIDER_ID, REFERENCE, walId);
    String qualifier = logEntry.getColumnQualifier().toString();
    var json = JsonParser.parseString(qualifier).getAsJsonObject();
    assertFalse(json.has("version"));
    assertFalse(json.has("tserverAddress"));
    var restored = readQualifier(qualifier);
    assertEquals(PROVIDER_ID, restored.getProviderId());
    assertEquals(REFERENCE, restored.getReference());
    assertEquals(walId, restored.getUniqueID());
    assertEquals(logEntry, restored);
    assertEquals(logEntry.hashCode(), restored.hashCode());
  }

  @Test
  public void testFromMetadataPreservesQualifierForDeletes() {
    String qualifier = """
        {"providerId": "%s", "tserverAddress": "localhost:9997",
         "uuid": "%s", "reference": "%s"}
        """.formatted(PROVIDER_ID, walId, REFERENCE);
    var logEntry = readQualifier(qualifier);
    assertEquals(LogEntry.fromReference(PROVIDER_ID, REFERENCE, walId), logEntry);
    assertEquals(new Text(qualifier), logEntry.getColumnQualifier());
    var mutation = new Mutation("1<");
    logEntry.deleteFromMutation(mutation);
    logEntry.addToMutation(mutation);
    var delete = mutation.getUpdates().get(0);
    assertTrue(delete.isDeleted());
    assertEquals(new Text(qualifier), new Text(delete.getColumnQualifier()));
    var update = mutation.getUpdates().get(1);
    assertEquals(0, update.getValue().length);
    assertEquals(new Text(qualifier), new Text(update.getColumnQualifier()));
  }

  @Test
  public void testBlankReferenceRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> LogEntry.fromReference(PROVIDER_ID, " ", walId));
  }

  @Test
  public void testLegacyMetadataQualifierRejected() {
    var legacyEntry = new SimpleImmutableEntry<>(
        new Key("1<", LogColumnFamily.STR_NAME, "-/file:/accumulo/wal/" + walId), new Value());
    assertThrows(IllegalArgumentException.class, () -> LogEntry.fromMetaWalEntry(legacyEntry));
  }

  @Test
  public void testProviderIdAllowsDotSeparatedAlphanumericComponents() {
    assertThrows(IllegalArgumentException.class,
        () -> LogEntry.fromReference("provider-id", REFERENCE, walId));
    assertThrows(IllegalArgumentException.class,
        () -> LogEntry.fromReference("provider_id", REFERENCE, walId));
    assertThrows(IllegalArgumentException.class,
        () -> LogEntry.fromReference("provider..id", REFERENCE, walId));
    assertDoesNotThrow(() -> LogEntry.fromReference("provider.id", REFERENCE, walId));
  }

  @Test
  public void testMalformedMetadata() {
    String qualifierWithBadUuid = """
        {"providerId":"example","uuid":"1-1-1-1-1","reference":"opaque"}
        """;
    for (String qualifier : new String[] {"{", "null", "{}", qualifierWithBadUuid}) {
      assertThrows(IllegalArgumentException.class, () -> readQualifier(qualifier));
    }
  }

  private static LogEntry readQualifier(String qualifier) {
    return LogEntry.fromMetaWalEntry(new SimpleImmutableEntry<>(
        new Key("1<", LogColumnFamily.STR_NAME, qualifier), new Value()));
  }

}
