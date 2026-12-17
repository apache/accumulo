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
package org.apache.accumulo.core.clientImpl;

import static org.easymock.EasyMock.createMock;
import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.replay;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.SortedMap;
import java.util.TreeMap;

import org.apache.accumulo.core.Constants;
import org.apache.accumulo.core.client.SampleNotPresentException;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.client.admin.InstanceOperations;
import org.apache.accumulo.core.client.admin.TableOperations;
import org.apache.accumulo.core.client.rfile.RFile;
import org.apache.accumulo.core.client.rfile.RFileWriter;
import org.apache.accumulo.core.client.sample.RowSampler;
import org.apache.accumulo.core.client.sample.SamplerConfiguration;
import org.apache.accumulo.core.conf.DefaultConfiguration;
import org.apache.accumulo.core.conf.Property;
import org.apache.accumulo.core.data.ColumnUpdate;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.accumulo.core.iteratorsImpl.IteratorConfigUtil;
import org.apache.accumulo.core.metadata.MetadataTable;
import org.apache.accumulo.core.metadata.StoredTabletFile;
import org.apache.accumulo.core.metadata.TabletFile;
import org.apache.accumulo.core.metadata.schema.DataFileValue;
import org.apache.accumulo.core.metadata.schema.MetadataSchema.TabletsSection.DataFileColumnFamily;
import org.apache.accumulo.core.metadata.schema.MetadataSchema.TabletsSection.TabletColumnFamily;
import org.apache.accumulo.core.sample.impl.SamplerConfigurationImpl;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.accumulo.core.util.Pair;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class OfflineIteratorTest {

  private static final TableId TABLE_ID = TableId.of("42");
  private static final String TABLE_NAME = "test_table";

  @TempDir
  private Path tempDir;

  @Test
  public void testBulkImportTimeAcrossMultipleTablets() throws Exception {
    Configuration hadoopConf = new Configuration();
    FileSystem localFs = FileSystem.getLocal(hadoopConf);

    StoredTabletFile bulkFileA = writeRFile(localFs, "t-0001", "bulkA.rf", null,
        Map.of(new Key("r1", "cf", "cq", 10L), new Value("a1"), new Key("r2", "cf", "cq", 999L),
            new Value("a2-bulk300"), new Key("r3", "cf", "cq", 50L), new Value("a3")));
    StoredTabletFile plainFileB = writeRFile(localFs, "t-0001", "plainB.rf", null,
        Map.of(new Key("r2", "cf", "cq", 400L), new Value("b2-400"),
            new Key("r3d", "cf", "cq", 200L), new Value("stale"), new Key("r4", "cf", "cq", 250L),
            new Value("b4")));
    Key deleteKey = new Key("r3d", "cf", "cq", 1L);
    deleteKey.setDeleted(true);
    StoredTabletFile bulkFileC = writeRFile(localFs, "t-0001", "bulkC.rf", null,
        Map.of(new Key("r3", "cf", "cq", 1L), new Value("c3-bulk600"), deleteKey, new Value()));
    StoredTabletFile bulkFileD = writeRFile(localFs, "t-0002", "bulkD.rf", null,
        Map.of(new Key("r5", "cf", "cq", 5L), new Value("d5")));
    StoredTabletFile bulkFileZero = writeRFile(localFs, "t-0002", "bulkZero.rf", null,
        Map.of(new Key("r6", "cf", "cq", 99L), new Value("z6")));

    KeyExtent tablet1 = new KeyExtent(TABLE_ID, new Text("r4"), null);
    KeyExtent tablet2 = new KeyExtent(TABLE_ID, null, new Text("r4"));

    TreeMap<Key,Value> metadata = new TreeMap<>();
    addTabletMetadata(metadata, tablet1, Map.of(bulkFileA, new DataFileValue(100, 3, 300L),
        plainFileB, new DataFileValue(100, 3), bulkFileC, new DataFileValue(100, 2, 600L)));
    addTabletMetadata(metadata, tablet2, Map.of(bulkFileD, new DataFileValue(100, 1, 700L),
        bulkFileZero, new DataFileValue(100, 1, 0L)));

    Map<String,String> tableConf = defaultTableConf();
    tableConf.putAll(IteratorConfigUtil.getInitialTableIterators());

    ClientContext context = mockClientContext(metadata, tableConf, hadoopConf);

    try (OfflineScanner scanner = new OfflineScanner(context, TABLE_ID, Authorizations.EMPTY)) {
      Map<Key,Value> expected = new TreeMap<>();
      expected.put(new Key("r1", "cf", "cq", 300L), new Value("a1"));
      expected.put(new Key("r2", "cf", "cq", 400L), new Value("b2-400"));
      expected.put(new Key("r3", "cf", "cq", 600L), new Value("c3-bulk600"));
      expected.put(new Key("r4", "cf", "cq", 250L), new Value("b4"));
      expected.put(new Key("r5", "cf", "cq", 700L), new Value("d5"));
      expected.put(new Key("r6", "cf", "cq", 0L), new Value("z6"));

      assertEquals(expected, scanAll(scanner));

      scanner.setRange(
          new Range(new Key("r1", "cf", "cq", 300L), true, new Key("r1", "cf", "cq", 300L), true));
      assertEquals(Map.of(new Key("r1", "cf", "cq", 300L), new Value("a1")), scanAll(scanner));

      scanner.setRange(
          new Range(new Key("r1", "cf", "cq", 10L), true, new Key("r1", "cf", "cq", 10L), true));
      assertTrue(scanAll(scanner).isEmpty());
    }
  }

  @Test
  public void testBulkImportTimeWithShuffledSources() throws Exception {
    Configuration hadoopConf = new Configuration();
    FileSystem localFs = FileSystem.getLocal(hadoopConf);

    StoredTabletFile bulk1 = writeRFile(localFs, "default_tablet", "shuffled1.rf", null,
        Map.of(new Key("b", "cf", "cq", 2L), new Value("in-1")));
    StoredTabletFile bulk2 = writeRFile(localFs, "default_tablet", "shuffled2.rf", null,
        Map.of(new Key("c", "cf", "cq", 5L), new Value("in-2")));
    StoredTabletFile plain = writeRFile(localFs, "default_tablet", "shuffled3.rf", null,
        Map.of(new Key("a", "cf", "cq", 75L), new Value("plain")));

    KeyExtent tablet = new KeyExtent(TABLE_ID, null, null);
    TreeMap<Key,Value> metadata = new TreeMap<>();
    addTabletMetadata(metadata, tablet, Map.of(bulk1, new DataFileValue(100, 1, 150L), bulk2,
        new DataFileValue(100, 1, 250L), plain, new DataFileValue(100, 1)));

    Map<String,String> tableConf = defaultTableConf();
    tableConf.put(Property.TABLE_SHUFFLE_SOURCES.getKey(), "true");

    ClientContext context = mockClientContext(metadata, tableConf, hadoopConf);

    try (OfflineScanner scanner = new OfflineScanner(context, TABLE_ID, Authorizations.EMPTY)) {
      Map<Key,Value> expected = new TreeMap<>();
      expected.put(new Key("a", "cf", "cq", 75L), new Value("plain"));
      expected.put(new Key("b", "cf", "cq", 150L), new Value("in-1"));
      expected.put(new Key("c", "cf", "cq", 250L), new Value("in-2"));

      assertEquals(expected, scanAll(scanner));
    }
  }

  @Test
  public void testBulkImportTimeWithSampling() throws Exception {
    Configuration hadoopConf = new Configuration();
    FileSystem localFs = FileSystem.getLocal(hadoopConf);

    SamplerConfiguration samplerConf = new SamplerConfiguration(RowSampler.class.getName());
    samplerConf.setOptions(Map.of("hasher", "murmur3_32", "modulus", "2"));

    Map<Key,Value> tablet1Data = new TreeMap<>();
    for (int i = 0; i < 10; i++) {
      tablet1Data.put(new Key(String.format("r%02d", i), "cf", "cq", 10L + i), new Value("v" + i));
    }
    Map<Key,Value> tablet2Data = new TreeMap<>();
    for (int i = 10; i < 20; i++) {
      tablet2Data.put(new Key(String.format("r%02d", i), "cf", "cq", 10L + i), new Value("v" + i));
    }

    StoredTabletFile sampledFile1 =
        writeRFile(localFs, "t-0001", "sampled1.rf", samplerConf, tablet1Data);
    StoredTabletFile sampledFile2 =
        writeRFile(localFs, "t-0002", "sampled2.rf", samplerConf, tablet2Data);
    StoredTabletFile unsampledFile = writeRFile(localFs, "default_tablet", "unsampled.rf", null,
        Map.of(new Key("z", "cf", "cq", 1L), new Value("vz")));

    Map<String,String> tableConf = defaultTableConf();
    for (Pair<String,String> prop : new SamplerConfigurationImpl(samplerConf).toTableProperties()) {
      tableConf.put(prop.getFirst(), prop.getSecond());
    }

    KeyExtent tablet1 = new KeyExtent(TABLE_ID, new Text("r09"), null);
    KeyExtent tablet2 = new KeyExtent(TABLE_ID, null, new Text("r09"));
    TreeMap<Key,Value> metadata = new TreeMap<>();
    addTabletMetadata(metadata, tablet1, Map.of(sampledFile1, new DataFileValue(100, 10, 800L)));
    addTabletMetadata(metadata, tablet2, Map.of(sampledFile2, new DataFileValue(100, 10, 850L)));

    ClientContext context = mockClientContext(metadata, tableConf, hadoopConf);

    try (OfflineScanner scanner = new OfflineScanner(context, TABLE_ID, Authorizations.EMPTY)) {
      scanner.setSamplerConfiguration(samplerConf);
      Map<Key,Value> actual = scanAll(scanner);
      assertFalse(actual.isEmpty());
      assertTrue(actual.size() < tablet1Data.size() + tablet2Data.size());
      boolean sawTablet1 = false;
      boolean sawTablet2 = false;
      for (Key key : actual.keySet()) {
        if (key.getRow().toString().compareTo("r09") <= 0) {
          sawTablet1 = true;
          assertEquals(800L, key.getTimestamp());
        } else {
          sawTablet2 = true;
          assertEquals(850L, key.getTimestamp());
        }
      }
      assertTrue(sawTablet1);
      assertTrue(sawTablet2);
    }

    KeyExtent singleTablet = new KeyExtent(TABLE_ID, null, null);
    TreeMap<Key,Value> missingSampleMetadata = new TreeMap<>();
    addTabletMetadata(missingSampleMetadata, singleTablet, Map.of(sampledFile1,
        new DataFileValue(100, 10, 800L), unsampledFile, new DataFileValue(100, 1, 900L)));

    ClientContext missingSampleContext =
        mockClientContext(missingSampleMetadata, tableConf, hadoopConf);
    try (OfflineScanner scanner =
        new OfflineScanner(missingSampleContext, TABLE_ID, Authorizations.EMPTY)) {
      scanner.setSamplerConfiguration(samplerConf);
      assertThrows(SampleNotPresentException.class, scanner::iterator);
    }
  }

  private StoredTabletFile writeRFile(FileSystem fs, String tabletDir, String name,
      SamplerConfiguration samplerConf, Map<Key,Value> entries) throws IOException {
    Path dir = tempDir.resolve("tables").resolve(TABLE_ID.canonical()).resolve(tabletDir);
    Files.createDirectories(dir);
    Path file = dir.resolve(name);
    var writerBuilder = RFile.newWriter().to(file.toAbsolutePath().toString()).withFileSystem(fs);
    if (samplerConf != null) {
      writerBuilder = writerBuilder.withSampler(samplerConf);
    }
    try (RFileWriter writer = writerBuilder.build()) {
      writer.startDefaultLocalityGroup();
      for (Entry<Key,Value> entry : new TreeMap<>(entries).entrySet()) {
        writer.append(entry.getKey(), entry.getValue());
      }
    }
    return new TabletFile(new org.apache.hadoop.fs.Path(file.toUri())).insert();
  }

  private static void addTabletMetadata(SortedMap<Key,Value> metadata, KeyExtent extent,
      Map<StoredTabletFile,DataFileValue> files) {
    Mutation mutation = TabletColumnFamily.createPrevRowMutation(extent);
    for (Entry<StoredTabletFile,DataFileValue> entry : files.entrySet()) {
      mutation.at().family(DataFileColumnFamily.NAME)
          .qualifier(entry.getKey().getMetaUpdateDelete()).put(entry.getValue().encode());
    }
    Text row = new Text(mutation.getRow());
    for (ColumnUpdate update : mutation.getUpdates()) {
      metadata.put(
          new Key(row, new Text(update.getColumnFamily()), new Text(update.getColumnQualifier())),
          new Value(update.getValue()));
    }
  }

  private static Map<String,String> defaultTableConf() {
    Map<String,String> conf = new HashMap<>();
    DefaultConfiguration.getInstance().getProperties(conf, k -> true);
    return conf;
  }

  private static ClientContext mockClientContext(SortedMap<Key,Value> metadata,
      Map<String,String> tableConf, Configuration hadoopConf) throws Exception {
    ClientContext context = createMock(ClientContext.class);
    TableOperations tableOps = createMock(TableOperations.class);
    InstanceOperations instanceOps = createMock(InstanceOperations.class);

    expect(context.createScanner(MetadataTable.NAME, Authorizations.EMPTY))
        .andAnswer(() -> new InMemoryScanner(metadata)).anyTimes();
    expect(context.getTableName(TABLE_ID)).andReturn(TABLE_NAME).anyTimes();
    expect(context.tableOperations()).andReturn(tableOps).anyTimes();
    expect(tableOps.getConfiguration(TABLE_NAME)).andReturn(tableConf).anyTimes();
    expect(context.instanceOperations()).andReturn(instanceOps).anyTimes();
    expect(instanceOps.getSystemConfiguration()).andReturn(defaultTableConf()).anyTimes();
    expect(context.getHadoopConf()).andReturn(hadoopConf).anyTimes();

    replay(context, tableOps, instanceOps);
    return context;
  }

  private static Map<Key,Value> scanAll(Scanner scanner) {
    Map<Key,Value> results = new TreeMap<>();
    for (Entry<Key,Value> entry : scanner) {
      results.put(entry.getKey(), entry.getValue());
    }
    return results;
  }

  private static final class InMemoryScanner extends ScannerOptions implements Scanner {

    private final SortedMap<Key,Value> entries;
    private Range range = new Range();
    private int batchSize = Constants.SCAN_BATCH_SIZE;
    private long readaheadThreshold = Constants.SCANNER_DEFAULT_READAHEAD_THRESHOLD;

    InMemoryScanner(SortedMap<Key,Value> entries) {
      this.entries = entries;
    }

    @Override
    public void setRange(Range range) {
      this.range = range;
    }

    @Override
    public Range getRange() {
      return range;
    }

    @Override
    public void setBatchSize(int size) {
      this.batchSize = size;
    }

    @Override
    public int getBatchSize() {
      return batchSize;
    }

    @Override
    public void enableIsolation() {}

    @Override
    public void disableIsolation() {}

    @Override
    public Iterator<Entry<Key,Value>> iterator() {
      List<Entry<Key,Value>> filtered = new ArrayList<>();
      for (Entry<Key,Value> entry : entries.entrySet()) {
        if (range.contains(entry.getKey())) {
          filtered.add(entry);
        }
      }
      return filtered.iterator();
    }

    @Override
    public Authorizations getAuthorizations() {
      return Authorizations.EMPTY;
    }

    @Override
    public long getReadaheadThreshold() {
      return readaheadThreshold;
    }

    @Override
    public void setReadaheadThreshold(long batches) {
      this.readaheadThreshold = batches;
    }
  }
}
