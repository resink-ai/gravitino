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
package org.apache.gravitino.flink.connector.fluss;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableMap;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.GenericInMemoryCatalog;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.apache.gravitino.flink.connector.utils.FakeFlussCatalogFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestGravitinoFlussCatalogFactory {

  private static final String PASSWORD = "s3cr3t-pw";

  /** Properties of a tenant's catalog as the fork's fluss provider stores them. */
  private static final Map<String, String> TENANT_CATALOG =
      ImmutableMap.<String, String>builder()
          .put("bootstrap.servers", "fluss-coordinator:9123")
          .put("client.security.protocol", "SASL")
          .put("client.security.sasl.mechanism", "PLAIN")
          .put("client.security.sasl.username", "acme")
          .put("client.security.sasl.password.ref", "fluss_acme")
          .put("resink.tenant", "acme")
          .put("resink.managed-by", "platform")
          .put("lake.catalog", "ice_acme")
          .build();

  @TempDir Path secretsDir;

  @Test
  void testConverterKeepsOnlyConnectionSettings() {
    Map<String, String> flink =
        FlussPropertiesConverter.INSTANCE.toFlinkCatalogProperties(TENANT_CATALOG);
    assertEquals(GravitinoFlussCatalogFactory.IDENTIFIER, flink.get("type"));
    assertEquals("fluss-coordinator:9123", flink.get("bootstrap.servers"));
    assertEquals("SASL", flink.get("client.security.protocol"));
    assertEquals("PLAIN", flink.get("client.security.sasl.mechanism"));
    assertEquals("fluss_acme", flink.get("client.security.sasl.password.ref"));
    assertEquals("acme", flink.get("resink.tenant"));
    // Lake options stay on the per-session path for now.
    assertFalse(flink.containsKey("lake.catalog"));
    assertFalse(flink.containsKey("resink.managed-by"));
  }

  @Test
  void testFlussOptionsResolveThePasswordFromTheSecretsDir() throws Exception {
    writeSecret("fluss_acme", PASSWORD + "\n");
    Map<String, String> options = flinkOptions(TENANT_CATALOG);

    Map<String, String> fluss = GravitinoFlussCatalogFactory.flussOptions(options, secretsDir);

    assertEquals("fluss", fluss.get("type"));
    assertEquals("fluss-coordinator:9123", fluss.get("bootstrap.servers"));
    assertEquals("acme", fluss.get("client.security.sasl.username"));
    assertEquals(PASSWORD, fluss.get("client.security.sasl.password"));
    assertFalse(fluss.containsKey("client.security.sasl.password.ref"));
    assertFalse(fluss.containsKey("resink.tenant"));
    assertFalse(fluss.containsKey(GravitinoCatalogManager.MANAGER_ID_OPTION));
  }

  @Test
  void testUserAndRefFollowTheTenant() throws Exception {
    // Same rule as the provider: with a tenant, the user is the tenant and the secret is
    // fluss_<tenant>, whatever the other properties say.
    writeSecret("fluss_acme", PASSWORD);
    Map<String, String> catalog = new HashMap<>(TENANT_CATALOG);
    catalog.put("client.security.sasl.username", "someone_else");
    catalog.put("client.security.sasl.password.ref", "fluss_other");
    Map<String, String> fluss =
        GravitinoFlussCatalogFactory.flussOptions(flinkOptions(catalog), secretsDir);
    assertEquals("acme", fluss.get("client.security.sasl.username"));
    assertEquals(PASSWORD, fluss.get("client.security.sasl.password"));
  }

  @Test
  void testWithoutTenantTheStoredUserAndRefAreUsed() throws Exception {
    writeSecret("fluss_svc", PASSWORD);
    Map<String, String> catalog = new HashMap<>(TENANT_CATALOG);
    catalog.remove("resink.tenant");
    catalog.put("client.security.sasl.username", "svc");
    catalog.put("client.security.sasl.password.ref", "fluss_svc");
    Map<String, String> fluss =
        GravitinoFlussCatalogFactory.flussOptions(flinkOptions(catalog), secretsDir);
    assertEquals("svc", fluss.get("client.security.sasl.username"));
    assertEquals(PASSWORD, fluss.get("client.security.sasl.password"));
  }

  @Test
  void testPlaintextCatalogHasNoPassword() {
    Map<String, String> catalog =
        ImmutableMap.of("bootstrap.servers", "fluss:9123", "client.security.protocol", "PLAINTEXT");
    Map<String, String> fluss =
        GravitinoFlussCatalogFactory.flussOptions(flinkOptions(catalog), secretsDir);
    assertNull(fluss.get("client.security.sasl.password"));
    assertEquals("fluss:9123", fluss.get("bootstrap.servers"));
  }

  @Test
  void testRefMustBeAPlainName() {
    Map<String, String> catalog = new HashMap<>(TENANT_CATALOG);
    catalog.remove("resink.tenant");
    catalog.put("client.security.sasl.password.ref", "../etc/passwd");
    assertThrows(
        IllegalArgumentException.class,
        () -> GravitinoFlussCatalogFactory.flussOptions(flinkOptions(catalog), secretsDir));
  }

  @Test
  void testMissingSecretNamesTheRefNotTheDir() {
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () ->
                GravitinoFlussCatalogFactory.flussOptions(
                    flinkOptions(TENANT_CATALOG), secretsDir));
    assertTrue(e.getMessage().contains("fluss_acme"), e.getMessage());
  }

  @Test
  void testInlinePasswordIsRefused() throws Exception {
    writeSecret("fluss_acme", PASSWORD);
    Map<String, String> options = flinkOptions(TENANT_CATALOG);
    options.put("client.security.sasl.password", "inline");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> GravitinoFlussCatalogFactory.flussOptions(options, secretsDir));
    assertFalse(e.getMessage().contains("inline"));
  }

  @Test
  void testCreateCatalogDelegatesToFlussOwnFactory() throws Exception {
    writeSecret("fluss_acme", PASSWORD);
    Map<String, String> options = flinkOptions(TENANT_CATALOG);
    options.put(GravitinoCatalogManager.MANAGER_ID_OPTION, "some-manager");
    String previous = System.getProperty(GravitinoFlussCatalogFactory.SECRETS_DIR_PROPERTY);
    System.setProperty(GravitinoFlussCatalogFactory.SECRETS_DIR_PROPERTY, secretsDir.toString());
    try {
      options.remove("type"); // Flink hands a factory its options without 'type'
      Catalog catalog =
          new GravitinoFlussCatalogFactory()
              .createCatalog(
                  new FactoryUtil.DefaultCatalogContext(
                      "fluss_acme_catalog",
                      options,
                      new Configuration(),
                      Thread.currentThread().getContextClassLoader()));
      // Flink picked the factory of type=fluss: Fluss's own (here a stand-in).
      assertInstanceOf(GenericInMemoryCatalog.class, catalog);
      Map<String, String> seen = FakeFlussCatalogFactory.lastOptions();
      assertEquals("fluss-coordinator:9123", seen.get("bootstrap.servers"));
      assertEquals("acme", seen.get("client.security.sasl.username"));
      assertEquals(PASSWORD, seen.get("client.security.sasl.password"));
      assertFalse(seen.containsKey(GravitinoCatalogManager.MANAGER_ID_OPTION));
    } finally {
      if (previous == null) {
        System.clearProperty(GravitinoFlussCatalogFactory.SECRETS_DIR_PROPERTY);
      } else {
        System.setProperty(GravitinoFlussCatalogFactory.SECRETS_DIR_PROPERTY, previous);
      }
    }
  }

  private static Map<String, String> flinkOptions(Map<String, String> gravitinoProperties) {
    return new HashMap<>(
        FlussPropertiesConverter.INSTANCE.toFlinkCatalogProperties(gravitinoProperties));
  }

  private void writeSecret(String ref, String value) throws Exception {
    Files.write(secretsDir.resolve(ref), value.getBytes(StandardCharsets.UTF_8));
  }
}
