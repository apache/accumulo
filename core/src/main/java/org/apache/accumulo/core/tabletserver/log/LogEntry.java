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

import static org.apache.accumulo.core.util.LazySingletons.GSON;

import java.util.Map.Entry;
import java.util.Objects;
import java.util.UUID;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.metadata.schema.MetadataSchema.TabletsSection.LogColumnFamily;
import org.apache.accumulo.core.spi.wal.WalProvider;
import org.apache.hadoop.io.Text;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;

import com.google.common.base.Preconditions;
import com.google.gson.JsonParseException;

public final class LogEntry {

  private record Metadata(String providerId, String uuid, String reference) {
  }

  private final String reference;
  private final String providerId;
  private final UUID uniqueId;
  private final @Nullable Text columnQualifier;

  private LogEntry(String reference, String providerId, UUID uniqueId,
      @Nullable Text columnQualifier) {
    this.reference = reference;
    this.providerId = providerId;
    this.uniqueId = uniqueId;
    this.columnQualifier = columnQualifier;
  }

  /** Creates a log entry for an opaque provider-owned reference and its separate WAL UUID. */
  public static LogEntry fromReference(String providerId, String reference, UUID uniqueId) {
    validateReference(providerId, reference);
    return new LogEntry(reference, providerId,
        Objects.requireNonNull(uniqueId, "WAL UUID must not be null"), null);
  }

  /** Validates provider identity and reference without constructing a log entry. */
  public static void validateReference(String providerId, String reference) {
    Preconditions.checkArgument(
        providerId != null && WalProvider.PROVIDER_ID_PATTERN.matcher(providerId).matches(),
        "Invalid WAL provider ID: %s", providerId);
    Preconditions.checkArgument(reference != null && !reference.isBlank(),
        "WAL reference must not be blank");
  }

  /**
   * Construct a new LogEntry object after deserializing it from a metadata entry.
   *
   * @param entry the metadata entry
   * @return a new LogEntry object constructed from the JSON stored in the column qualifier
   * @throws IllegalArgumentException if the WAL reference or serialized format is invalid
   */
  public static LogEntry fromMetaWalEntry(Entry<Key,Value> entry) {
    Key key = entry.getKey();
    validateFamily(key);
    Text qualifier = key.getColumnQualifier();
    Metadata metadata = parseMetadata(qualifier.toString());
    return new LogEntry(metadata.reference(), metadata.providerId(), validateUuid(metadata),
        qualifier);
  }

  /** Reads and validates WAL metadata without retaining a log entry or its qualifier. */
  public static String getProviderIdFromMetadata(Key key) {
    validateFamily(key);
    Metadata metadata = parseMetadata(key.getColumnQualifierData().toString());
    validateUuid(metadata);
    return metadata.providerId();
  }

  private static void validateFamily(Key key) {
    if (key.compareColumnFamily(LogColumnFamily.NAME) != 0) {
      throw new IllegalArgumentException("The provided metadata entry's column family is "
          + key.getColumnFamily() + " instead of " + LogColumnFamily.NAME);
    }
  }

  private static Metadata parseMetadata(String qualifier) {
    try {
      Metadata metadata = GSON.get().fromJson(qualifier, Metadata.class);
      Preconditions.checkArgument(metadata != null && metadata.uuid() != null,
          "Missing WAL UUID in metadata qualifier");
      validateReference(metadata.providerId(), metadata.reference());
      return metadata;
    } catch (JsonParseException e) {
      throw new IllegalArgumentException("Malformed WAL metadata qualifier", e);
    }
  }

  private static UUID validateUuid(Metadata metadata) {
    UUID uuid = UUID.fromString(metadata.uuid());
    Preconditions.checkArgument(uuid.toString().equals(metadata.uuid()),
        "Malformed WAL UUID in metadata: %s", metadata.uuid());
    return uuid;
  }

  /** Returns the raw provider-owned WAL reference. */
  public String getReference() {
    return reference;
  }

  public String getProviderId() {
    return providerId;
  }

  @NonNull
  public UUID getUniqueID() {
    return uniqueId;
  }

  @Override
  public String toString() {
    StringBuilder buf = new StringBuilder();
    buf.append("providerId").append(getProviderId());
    buf.append("reference").append(getReference());
    buf.append("uniqueId").append(getUniqueID());
    return buf.toString();
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (other instanceof LogEntry) {
      LogEntry that = (LogEntry) other;
      return reference.equals(that.reference) && providerId.equals(that.providerId)
          && uniqueId.equals(that.uniqueId);
    }
    return false;
  }

  @Override
  public int hashCode() {
    return Objects.hash(providerId, reference, uniqueId);
  }

  /**
   * Get the Text that should be used as the column qualifier to store this as a metadata entry.
   */
  public Text getColumnQualifier() {
    return columnQualifier == null
        ? new Text(GSON.get().toJson(new Metadata(providerId, uniqueId.toString(), reference)))
        : new Text(columnQualifier);
  }

  /**
   * Put a delete marker in the provided mutation for this LogEntry.
   *
   * @param mutation the mutation to update
   */
  public void deleteFromMutation(Mutation mutation) {
    mutation.putDelete(LogColumnFamily.NAME, getColumnQualifier());
  }

  /**
   * Put this LogEntry into the provided mutation.
   *
   * @param mutation the mutation to update
   */
  public void addToMutation(Mutation mutation) {
    mutation.put(LogColumnFamily.NAME, getColumnQualifier(), new Value());
  }

}
