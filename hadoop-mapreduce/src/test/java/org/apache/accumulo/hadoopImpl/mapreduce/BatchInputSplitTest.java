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
package org.apache.accumulo.hadoopImpl.mapreduce;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.accumulo.core.client.IteratorSetting;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.iterators.user.SummingCombiner;
import org.apache.accumulo.core.iterators.user.WholeRowIterator;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.Test;

public class BatchInputSplitTest {

  @Test
  public void testSimpleWritable() throws IOException {
    List<Range> ranges = Collections.singletonList(new Range(new Key("a"), new Key("b")));
    BatchInputSplit split =
        new BatchInputSplit("table", TableId.of("1"), ranges, new String[] {"localhost"});

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    split.write(dos);

    BatchInputSplit newSplit = new BatchInputSplit();

    ByteArrayInputStream bais = new ByteArrayInputStream(baos.toByteArray());
    DataInputStream dis = new DataInputStream(bais);
    newSplit.readFields(dis);

    assertEquals(split.getTableName(), newSplit.getTableName());
    assertEquals(split.getTableId(), newSplit.getTableId());
    assertEquals(split.getRanges(), newSplit.getRanges());
    assertArrayEquals(split.getLocations(), newSplit.getLocations());
  }

  @Test
  public void testAllFieldsWritable() throws IOException {
    List<Range> ranges = Collections.singletonList(new Range(new Key("a"), new Key("b")));
    BatchInputSplit split =
        new BatchInputSplit("table", TableId.of("1"), ranges, new String[] {"localhost"});

    Set<IteratorSetting.Column> fetchedColumns = new HashSet<>();

    fetchedColumns.add(new IteratorSetting.Column(new Text("colf1"), new Text("colq1")));
    fetchedColumns.add(new IteratorSetting.Column(new Text("colf2"), new Text("colq2")));

    // Fake some iterators
    ArrayList<IteratorSetting> iterators = new ArrayList<>();
    IteratorSetting setting = new IteratorSetting(50, SummingCombiner.class);
    setting.addOption("foo", "bar");
    iterators.add(setting);

    setting = new IteratorSetting(100, WholeRowIterator.class);
    setting.addOption("bar", "foo");
    iterators.add(setting);

    split.setTableName("table");
    split.setFetchedColumns(fetchedColumns);
    split.setIterators(iterators);

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    split.write(dos);

    BatchInputSplit newSplit = new BatchInputSplit();

    ByteArrayInputStream bais = new ByteArrayInputStream(baos.toByteArray());
    DataInputStream dis = new DataInputStream(bais);
    newSplit.readFields(dis);

    assertEquals(split.getRanges(), newSplit.getRanges());
    assertArrayEquals(split.getLocations(), newSplit.getLocations());

    assertEquals(split.getTableName(), newSplit.getTableName());
    assertEquals(split.getFetchedColumns(), newSplit.getFetchedColumns());
    assertEquals(split.getIterators(), newSplit.getIterators());
  }

  private static long getLength(Range... ranges) throws IOException {
    return new BatchInputSplit("table", TableId.of("1"), List.of(ranges),
        new String[] {"localhost"}).getLength();
  }

  private static byte[] filledRow(int length) {
    byte[] row = new byte[length];
    Arrays.fill(row, (byte) 0xFF);
    return row;
  }

  @Test
  public void testGetLengthRangeOverflow() throws IOException {
    Range small = new Range(new Key("a"), new Key("b"));
    Range negative = new Range(new Key("aaaaaaa"), new Key(filledRow(7)));
    // every bit of the first seven bytes differs and the row lengths differ
    Range zero = new Range(new Key(new byte[7]), new Key(filledRow(8)));

    assertEquals(Long.MAX_VALUE, getLength(negative));
    assertEquals(Long.MAX_VALUE, getLength(zero));
    assertEquals(Long.MAX_VALUE, getLength(small, negative));
    assertEquals(Long.MAX_VALUE, getLength(negative, small));
    // two negative lengths can wrap around to a positive sum
    assertEquals(Long.MAX_VALUE, getLength(negative, negative));
    // a zero length would otherwise be hidden by the other range
    assertEquals(Long.MAX_VALUE, getLength(zero, small));
  }

  @Test
  public void testGetLengthSumOverflow() throws IOException {
    // the length of this range is positive, but adding it twice overflows
    Range large = new Range(new Key(new byte[7]), new Key("aaaaaaa"));

    long length = getLength(large);
    assertTrue(length > 0 && length < Long.MAX_VALUE, "Unexpected length " + length);
    assertEquals(Long.MAX_VALUE, getLength(large, large));
    // enough ranges for the sum to wrap around to a positive number
    assertEquals(Long.MAX_VALUE, getLength(large, large, large));
  }

  @Test
  public void testGetLengthWithoutOverflow() throws IOException {
    Range range = new Range(new Key("a"), new Key("b"));
    // ('a' ^ 'b') << 8, plus 1 for each range
    assertEquals(769, getLength(range));
    assertEquals(1538, getLength(range, range));
  }
}
