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
package org.apache.gravitino.flink.connector.paimon;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConstants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestPaimonSecrets {

  @TempDir Path dir;

  @Test
  public void testTenantRuleResolvesJdbcAndS3() throws IOException {
    write("paimon_acme_jdbc_password", " jdbc-pw\n");
    write("paimon_acme_s3_access_key_id", "ak");
    write("paimon_acme_s3_secret_access_key", "sk");
    Map<String, String> options = jdbcS3();
    options.put(PaimonSecrets.TENANT, "acme");

    PaimonSecrets.resolve(options, dir);

    assertEquals("jdbc-pw", options.get(PaimonConstants.PAIMON_JDBC_PASSWORD));
    assertEquals("ak", options.get(PaimonConstants.S3_ACCESS_KEY));
    assertEquals("sk", options.get(PaimonConstants.S3_SECRET_KEY));
    assertFalse(options.containsKey(PaimonSecrets.TENANT));
  }

  @Test
  public void testTenantRuleIgnoresReferenceProperties() throws IOException {
    write("paimon_acme_jdbc_password", "acme-pw");
    write("other", "other-pw");
    Map<String, String> options = jdbcLocal();
    options.put(PaimonSecrets.TENANT, "acme");
    options.put(PaimonSecrets.JDBC_PASSWORD_REF, "other");

    PaimonSecrets.resolve(options, dir);

    assertEquals("acme-pw", options.get(PaimonConstants.PAIMON_JDBC_PASSWORD));
    assertFalse(options.containsKey(PaimonSecrets.JDBC_PASSWORD_REF));
  }

  @Test
  public void testReferencePropertiesWithoutTenant() throws IOException {
    write("lake_jdbc", "jdbc-pw");
    write("lake_ak", "ak");
    write("lake_sk", "sk");
    Map<String, String> options = jdbcS3();
    options.put(PaimonSecrets.JDBC_PASSWORD_REF, "lake_jdbc");
    options.put(PaimonSecrets.S3_ACCESS_KEY_REF, "lake_ak");
    options.put(PaimonSecrets.S3_SECRET_KEY_REF, "lake_sk");

    PaimonSecrets.resolve(options, dir);

    assertEquals("jdbc-pw", options.get(PaimonConstants.PAIMON_JDBC_PASSWORD));
    assertEquals("ak", options.get(PaimonConstants.S3_ACCESS_KEY));
    assertEquals("sk", options.get(PaimonConstants.S3_SECRET_KEY));
    assertFalse(options.containsKey(PaimonSecrets.S3_ACCESS_KEY_REF));
  }

  @Test
  public void testInlineValuesAreKept() {
    Map<String, String> options = jdbcS3();
    options.put(PaimonSecrets.TENANT, "acme");
    options.put(PaimonConstants.PAIMON_JDBC_PASSWORD, "given");
    options.put(PaimonConstants.S3_ACCESS_KEY, "given-ak");
    options.put(PaimonConstants.S3_SECRET_KEY, "given-sk");

    // No files: nothing is read.
    PaimonSecrets.resolve(options, dir);

    assertEquals("given", options.get(PaimonConstants.PAIMON_JDBC_PASSWORD));
    assertEquals("given-ak", options.get(PaimonConstants.S3_ACCESS_KEY));
  }

  @Test
  public void testOnlyNeededSecretsAreRead() {
    // A filesystem metastore on a local warehouse needs no secret, tenant or not.
    Map<String, String> options = new HashMap<>();
    options.put(PaimonConstants.WAREHOUSE, "file:///data/paimon");
    options.put(PaimonSecrets.TENANT, "acme");

    PaimonSecrets.resolve(options, dir);

    assertNull(options.get(PaimonConstants.PAIMON_JDBC_PASSWORD));
    assertNull(options.get(PaimonConstants.S3_ACCESS_KEY));
  }

  @Test
  public void testNoReferenceLeavesOptionsAsTheyAre() {
    Map<String, String> options = jdbcS3();

    PaimonSecrets.resolve(options, dir);

    assertNull(options.get(PaimonConstants.PAIMON_JDBC_PASSWORD));
    assertNull(options.get(PaimonConstants.S3_ACCESS_KEY));
  }

  @Test
  public void testMissingFileNamesReferenceAndProperty() throws IOException {
    write("paimon_acme_jdbc_password", "jdbc-pw");
    Map<String, String> options = jdbcS3();
    options.put(PaimonSecrets.TENANT, "acme");

    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> PaimonSecrets.resolve(options, dir));

    assertTrue(e.getMessage().contains("'paimon_acme_s3_access_key_id'"), e.getMessage());
    assertTrue(e.getMessage().contains("s3-access-key-id"), e.getMessage());
    assertFalse(e.getMessage().contains("jdbc-pw"), e.getMessage());
  }

  @Test
  public void testReferenceCannotLeaveTheDirectory() {
    Map<String, String> options = jdbcLocal();
    options.put(PaimonSecrets.JDBC_PASSWORD_REF, "../etc/passwd");

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> PaimonSecrets.resolve(options, dir));
    assertTrue(e.getMessage().contains("jdbc-password"), e.getMessage());
  }

  @Test
  public void testIsS3() {
    assertTrue(PaimonSecrets.isS3("s3://warehouse/paimon/"));
    assertTrue(PaimonSecrets.isS3("S3A://warehouse/"));
    assertFalse(PaimonSecrets.isS3("oss://bucket/"));
    assertFalse(PaimonSecrets.isS3("file:///data"));
    assertFalse(PaimonSecrets.isS3(null));
  }

  private static Map<String, String> jdbcS3() {
    Map<String, String> options = jdbcLocal();
    options.put(PaimonConstants.WAREHOUSE, "s3://warehouse/paimon/acme/");
    return options;
  }

  private static Map<String, String> jdbcLocal() {
    Map<String, String> options = new HashMap<>();
    options.put(PaimonConstants.METASTORE, "jdbc");
    options.put(PaimonConstants.URI, "jdbc:postgresql://postgres:5432/paimon");
    options.put(PaimonConstants.WAREHOUSE, "file:///data/paimon");
    return options;
  }

  private void write(String name, String content) throws IOException {
    Files.write(dir.resolve(name), content.getBytes(UTF_8));
  }
}
