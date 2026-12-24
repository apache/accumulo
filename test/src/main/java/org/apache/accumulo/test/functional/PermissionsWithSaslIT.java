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
package org.apache.accumulo.test.functional;

import static org.apache.accumulo.test.harness.AccumuloITBase.MINI_CLUSTER_ONLY;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import java.time.Duration;

import org.apache.accumulo.test.harness.MiniClusterHarness;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Run {@link PermissionsIT} with SASL/Kerberos enabled to verify permissions including delegation
 * token access.
 */
@Tag(MINI_CLUSTER_ONLY)
public class PermissionsWithSaslIT extends PermissionsIT {

  @RegisterExtension
  static final EnableSaslExtension ENABLE_SASL = new EnableSaslExtension();

  private static final class EnableSaslExtension implements BeforeAllCallback, AfterAllCallback {
    private String prevUseKrb;
    private boolean propModified;

    @Override
    public void beforeAll(ExtensionContext context) {
      assumeFalse(
          MiniClusterHarness.TRUE
              .equals(System.getProperty(MiniClusterHarness.USE_SSL_FOR_IT_OPTION)),
          "Cannot use both SSL and SASL/Kerberos");
      prevUseKrb = System.getProperty(MiniClusterHarness.USE_KERBEROS_FOR_IT_OPTION);
      System.setProperty(MiniClusterHarness.USE_KERBEROS_FOR_IT_OPTION, "true");
      propModified = true;
    }

    @Override
    public void afterAll(ExtensionContext context) {
      if (propModified) {
        if (prevUseKrb == null) {
          System.clearProperty(MiniClusterHarness.USE_KERBEROS_FOR_IT_OPTION);
        } else {
          System.setProperty(MiniClusterHarness.USE_KERBEROS_FOR_IT_OPTION, prevUseKrb);
        }
        propModified = false;
        prevUseKrb = null;
      }
    }
  }

  @Override
  protected Duration defaultTimeout() {
    return Duration.ofMinutes(2);
  }

  @BeforeEach
  public void verifySaslEnabled() {
    assertTrue(saslEnabled(), "Expected SASL to be enabled");
  }
}
