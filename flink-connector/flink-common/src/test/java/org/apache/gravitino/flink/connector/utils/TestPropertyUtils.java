/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.flink.connector.utils;

import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Upstream's secrets overlay needs the server secrets API, which Gravitino 1.3.1 does not have. The
 * fork keeps the two entry points as copies; see flink-connector/RESINK.md.
 */
public class TestPropertyUtils {

  @Test
  void testPropertiesWithSecretsReturnsMutableCopy() {
    Map<String, String> source = Map.of("jdbc-password", "******", "visible", "ok");
    Map<String, String> merged = PropertyUtils.propertiesWithSecrets(source, null);
    Assertions.assertEquals(source, merged);
    merged.put("extra", "x");
    Assertions.assertFalse(source.containsKey("extra"));
  }

  @Test
  void testWithoutInternalOptionsDropsTheStoreBinding() {
    Map<String, String> source =
        Map.of(GravitinoCatalogManager.MANAGER_ID_OPTION, "id", "warehouse", "file:///w");
    Map<String, String> result = PropertyUtils.withoutInternalOptions(source);
    Assertions.assertEquals(Map.of("warehouse", "file:///w"), result);
    result.put("extra", "x");
  }

  @Test
  void testPropertiesWithSecretsNullProperties() {
    Map<String, String> merged = PropertyUtils.propertiesWithSecrets(null, null);
    Assertions.assertTrue(merged.isEmpty());
    merged.put("k", "v");
  }

  @Test
  void testPropertiesWithSecretsAndCredentialsDoesNotOverlay() {
    Map<String, String> source = new HashMap<>();
    source.put("s3-endpoint", "http://s3.example.com");
    Map<String, String> merged =
        PropertyUtils.propertiesWithSecretsAndCredentials(source, null, null);
    Assertions.assertEquals(source, merged);
    Assertions.assertNotSame(source, merged);
  }
}
