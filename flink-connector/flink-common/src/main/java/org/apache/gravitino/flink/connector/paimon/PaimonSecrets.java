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

import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConstants;
import org.apache.gravitino.flink.connector.utils.ResinkSecrets;
import org.apache.gravitino.storage.S3Properties;

/**
 * Fills in the secrets a {@code lakehouse-paimon} catalog holds but Gravitino never returns ({@code
 * jdbc-password}, {@code s3-access-key-id}, {@code s3-secret-access-key}: hidden properties), from
 * the secrets directory of {@link ResinkSecrets}.
 *
 * <p>Which file holds a secret:
 *
 * <ul>
 *   <li>with {@value #TENANT} set (the platform's per-workspace catalogs): {@code
 *       paimon_<tenant>_jdbc_password}, {@code paimon_<tenant>_s3_access_key_id} and {@code
 *       paimon_<tenant>_s3_secret_access_key}; a reference property is then ignored, so a catalog
 *       cannot name another workspace's files;
 *   <li>without it: the reference properties {@value #JDBC_PASSWORD_REF}, {@value
 *       #S3_ACCESS_KEY_REF} and {@value #S3_SECRET_KEY_REF}, when set.
 * </ul>
 *
 * <p>A secret is needed only where Paimon uses it: the JDBC password with {@code metastore=jdbc},
 * the S3 keys with an {@code s3://} or {@code s3a://} warehouse. A value already in the options (a
 * {@code CREATE CATALOG} that gives it, or a credential Gravitino vends, which {@link
 * GravitinoPaimonCatalog#open()} applies first) is kept, so no file is read for it. A needed secret
 * whose file is missing fails with the name of the reference and of the option. Resolved values go
 * only to the inner Paimon catalog's options: they are never stored in Gravitino or in the catalog
 * store, and never logged.
 */
final class PaimonSecrets {

  /** Catalog property naming the workspace, set by the platform. */
  static final String TENANT = "resink.tenant";

  /** Catalog property naming the file of the JDBC password. */
  static final String JDBC_PASSWORD_REF = "jdbc-password.ref";

  /** Catalog property naming the file of the S3 access key id. */
  static final String S3_ACCESS_KEY_REF = "s3-access-key-id.ref";

  /** Catalog property naming the file of the S3 secret access key. */
  static final String S3_SECRET_KEY_REF = "s3-secret-access-key.ref";

  private static final String REF_PREFIX = "paimon_";
  private static final String JDBC_METASTORE = "jdbc";

  private PaimonSecrets() {}

  /**
   * Resolves the hidden secrets into the inner catalog's options and removes the reference
   * properties.
   *
   * @param paimonOptions the inner Paimon catalog's options, changed in place
   * @param secretsDir the secrets directory
   */
  static void resolve(Map<String, String> paimonOptions, Path secretsDir) {
    String tenant = paimonOptions.remove(TENANT);
    String jdbcRef = paimonOptions.remove(JDBC_PASSWORD_REF);
    String accessRef = paimonOptions.remove(S3_ACCESS_KEY_REF);
    String secretRef = paimonOptions.remove(S3_SECRET_KEY_REF);
    if (StringUtils.isNotEmpty(tenant)) {
      jdbcRef = REF_PREFIX + tenant + "_jdbc_password";
      accessRef = REF_PREFIX + tenant + "_s3_access_key_id";
      secretRef = REF_PREFIX + tenant + "_s3_secret_access_key";
    }
    if (JDBC_METASTORE.equalsIgnoreCase(paimonOptions.get(PaimonConstants.METASTORE))) {
      fill(
          paimonOptions,
          PaimonConstants.PAIMON_JDBC_PASSWORD,
          PaimonConstants.GRAVITINO_JDBC_PASSWORD,
          jdbcRef,
          secretsDir);
    }
    if (isS3(paimonOptions.get(PaimonConstants.WAREHOUSE))) {
      fill(
          paimonOptions,
          PaimonConstants.S3_ACCESS_KEY,
          S3Properties.GRAVITINO_S3_ACCESS_KEY_ID,
          accessRef,
          secretsDir);
      fill(
          paimonOptions,
          PaimonConstants.S3_SECRET_KEY,
          S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY,
          secretRef,
          secretsDir);
    }
  }

  /**
   * Returns whether a warehouse is on S3, where Paimon's {@code paimon-s3} file IO reads its
   * settings from the catalog options only.
   *
   * @param warehouse the warehouse, may be null
   * @return true for an {@code s3://} or {@code s3a://} warehouse
   */
  static boolean isS3(String warehouse) {
    if (warehouse == null) {
      return false;
    }
    String w = warehouse.toLowerCase(Locale.ROOT);
    return w.startsWith("s3://") || w.startsWith("s3a://");
  }

  // key: the Paimon option; property: the Gravitino catalog property it comes from (for errors)
  private static void fill(
      Map<String, String> options, String key, String property, String ref, Path dir) {
    if (ref == null || StringUtils.isNotEmpty(options.get(key))) {
      return;
    }
    options.put(key, ResinkSecrets.read(dir, ref, property));
  }
}
