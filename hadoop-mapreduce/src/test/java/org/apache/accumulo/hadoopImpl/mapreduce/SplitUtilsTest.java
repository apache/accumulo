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

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Range;
import org.junit.jupiter.api.Test;

public class SplitUtilsTest {

  @Test
  public void testGetRangeLengthOverflow() {
    byte[] end = new byte[7];
    Arrays.fill(end, (byte) 0xFF);
    // the estimate overflows to a negative number
    assertEquals(Long.MAX_VALUE,
        SplitUtils.getRangeLength(new Range(new Key("aaaaaaa"), new Key(end))));

    // every bit of the first seven bytes differs and the row lengths differ, so the estimate
    // overflows to zero
    byte[] longerEnd = new byte[8];
    Arrays.fill(longerEnd, (byte) 0xFF);
    assertEquals(Long.MAX_VALUE,
        SplitUtils.getRangeLength(new Range(new Key(new byte[7]), new Key(longerEnd))));
  }

  @Test
  public void testGetRangeLength() {
    // ('a' ^ 'b') << 8, plus 1
    assertEquals(769, SplitUtils.getRangeLength(new Range(new Key("a"), new Key("b"))));
  }
}
