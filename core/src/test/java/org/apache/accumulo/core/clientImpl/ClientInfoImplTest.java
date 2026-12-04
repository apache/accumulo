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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class ClientInfoImplTest {

  @TempDir
  private static Path confDir;

  /**
   * A relative include is resolved against the directory containing the client properties file.
   */
  @Test
  public void testLoadWithInclude() throws Exception {
    Path includedPropsFile = confDir.resolve("included.properties");
    Path clientPropsFile = confDir.resolve("accumulo-client.properties");
    Files.writeString(includedPropsFile, "auth.principal=root\n");
    Files.write(clientPropsFile, List.of("instance.name=myinstance",
        "instance.zookeepers=zoo1:2181,zoo2:2181", "include=included.properties"));

    Properties expected = new Properties();
    expected.setProperty("instance.name", "myinstance");
    expected.setProperty("instance.zookeepers", "zoo1:2181,zoo2:2181");
    expected.setProperty("auth.principal", "root");

    assertEquals(expected, ClientInfoImpl.toProperties(clientPropsFile));
    assertEquals(expected, ClientInfoImpl.toProperties(clientPropsFile.toString()));
    assertEquals(expected, ClientInfoImpl.toProperties(clientPropsFile.toUri().toURL()));
  }

  /**
   * A missing client properties file fails to load.
   */
  @Test
  public void testMissingFile() {
    Path nonexistentPropsFile = confDir.resolve("missing.properties");
    assertThrows(IllegalArgumentException.class,
        () -> ClientInfoImpl.toProperties(nonexistentPropsFile));
  }

  /**
   * An include of a missing file fails to load.
   */
  @Test
  public void testMissingInclude() throws Exception {
    Path propsFileWithBadInclude = confDir.resolve("missing-include.properties");
    Files.write(propsFileWithBadInclude,
        List.of("instance.name=myinstance", "include=does-not-exist.properties"));
    assertThrows(IllegalArgumentException.class,
        () -> ClientInfoImpl.toProperties(propsFileWithBadInclude));
  }

  /**
   * When a key is repeated, the last value wins.
   */
  @Test
  public void testDuplicateKeyLastWins() throws Exception {
    Path propsFileWithDuplicateKey = confDir.resolve("duplicate.properties");
    Files.write(propsFileWithDuplicateKey, List.of("instance.name=first", "instance.name=second"));
    assertEquals("second",
        ClientInfoImpl.toProperties(propsFileWithDuplicateKey).getProperty("instance.name"));
  }

  /**
   * A variable naming another property is interpolated, while an unknown variable is kept as is.
   */
  @Test
  public void testInterpolation() throws Exception {
    Path propsFileWithVariables = confDir.resolve("interpolation.properties");
    Files.write(propsFileWithVariables, List.of("instance.name=myinstance",
        "auth.principal=${instance.name}-user", "auth.token=pass${unknown}word"));

    Properties loaded = ClientInfoImpl.toProperties(propsFileWithVariables);
    assertEquals("myinstance-user", loaded.getProperty("auth.principal"));
    assertEquals("pass${unknown}word", loaded.getProperty("auth.token"));
  }

  /**
   * Variables that reference each other in a cycle fail to load.
   */
  @Test
  public void testCircularReference() throws Exception {
    Path propsFileWithCycle = confDir.resolve("circular.properties");
    Files.write(propsFileWithCycle,
        List.of("instance.name=${auth.principal}", "auth.principal=${instance.name}"));
    assertThrows(IllegalArgumentException.class,
        () -> ClientInfoImpl.toProperties(propsFileWithCycle));
  }

  /**
   * A file written by java.util.Properties loads back unchanged, including escapes and whitespace.
   */
  @Test
  public void testRoundTrip() throws Exception {
    Properties expected = new Properties();
    expected.setProperty("instance.name", "myinstance");
    expected.setProperty("instance.zookeepers", "zoo1:2181,zoo2:2181");
    expected.setProperty("auth.token", "p:a=s\\s#w!o${r}d, with spaces ");
    expected.setProperty("auth.principal", " leading space");
    expected.setProperty("sasl.kerberos.server.primary", "");
    expected.setProperty("ssl.truststore.path", "C:\\path\\to\\store");
    expected.setProperty("batch.writer.durability", "caf\u00e9");

    Path storedPropsFile = confDir.resolve("roundtrip.properties");
    try (OutputStream out = Files.newOutputStream(storedPropsFile)) {
      expected.store(out, "a comment");
    }
    assertEquals(expected, ClientInfoImpl.toProperties(storedPropsFile));
  }
}
