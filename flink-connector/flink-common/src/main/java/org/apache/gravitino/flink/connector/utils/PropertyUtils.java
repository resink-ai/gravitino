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

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.HadoopUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Utility methods for Flink connector properties. */
public class PropertyUtils {

  @SuppressWarnings("UnusedVariable")
  private static final Logger LOG = LoggerFactory.getLogger(PropertyUtils.class);

  public static final String HIVE_PREFIX = "hive.";
  public static final String HADOOP_PREFIX = "hadoop.";
  public static final String FS_PREFIX = "fs.";
  public static final String DFS_PREFIX = "dfs.";

  /**
   * Returns a copy of Flink catalog options without the connector's internal options (the store
   * binding {@link GravitinoCatalogManager#MANAGER_ID_OPTION}). Use it before options are stored in
   * Gravitino or passed to a native catalog.
   *
   * @param options Flink catalog options
   * @return a mutable copy without internal options
   */
  public static Map<String, String> withoutInternalOptions(Map<String, String> options) {
    Map<String, String> copy = new HashMap<>(options);
    copy.remove(GravitinoCatalogManager.MANAGER_ID_OPTION);
    return copy;
  }

  /**
   * Returns a mutable copy of {@code properties}.
   *
   * <p>Resink fork stub: upstream overlays plaintext from the server's secrets API ({@code
   * SupportsSecrets#getSecrets()}), which Gravitino 1.3.1 does not have. The signature is kept so
   * the shared sources stay close to upstream; drop this stub when the fork rebases onto a release
   * with the secrets API. See {@code flink-connector/RESINK.md}.
   *
   * @param properties properties (may be null)
   * @param ignored unused
   * @return a mutable copy
   */
  public static Map<String, String> propertiesWithSecrets(
      Map<String, String> properties, Object ignored) {
    return new HashMap<>(properties == null ? Collections.emptyMap() : properties);
  }

  /**
   * Returns a mutable copy of {@code properties}; secrets and credentials are not overlaid.
   *
   * <p>Resink fork stub: upstream overlays the secrets API and the credential infos ({@code
   * CredentialInfos}), neither of which Gravitino 1.3.1 has. See {@code flink-connector/RESINK.md}.
   *
   * @param properties properties (may be null)
   * @param ignored unused
   * @param ignored2 unused
   * @return a mutable copy
   */
  public static Map<String, String> propertiesWithSecretsAndCredentials(
      Map<String, String> properties, Object ignored, @Nullable Object ignored2) {
    return new HashMap<>(properties == null ? Collections.emptyMap() : properties);
  }

  /**
   * Gets Hadoop and Hive properties.
   *
   * @param properties the source properties
   * @return Hadoop and Hive properties
   */
  public static Map<String, String> getHadoopAndHiveProperties(Map<String, String> properties) {
    if (properties == null) {
      return Collections.emptyMap();
    }

    return properties.entrySet().stream()
        .filter(
            entry ->
                entry.getKey().startsWith(HADOOP_PREFIX)
                    || entry.getKey().startsWith(FS_PREFIX)
                    || entry.getKey().startsWith(DFS_PREFIX)
                    || entry.getKey().startsWith(HIVE_PREFIX))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  /**
   * Extracts Hadoop configuration from the given options and removes Hadoop-prefixed options.
   *
   * <p>Options with the {@code hadoop.} prefix are written to Hadoop configuration without the
   * prefix. Options with the {@code fs.} or {@code dfs.} prefix are written as-is.
   *
   * @param options mutable options to extract Hadoop configuration from
   * @return Hadoop configuration containing extracted Hadoop options
   */
  public static Configuration extractHadoopConfiguration(Map<String, String> options) {
    Map<String, String> hadoopProps = new HashMap<>();
    options
        .entrySet()
        .removeIf(
            entry -> {
              String hadoopKey = toHadoopConfKey(entry.getKey());
              if (hadoopKey == null) {
                return false;
              }

              hadoopProps.put(hadoopKey, entry.getValue());
              return true;
            });

    Configuration conf = HadoopUtils.getHadoopConfiguration(Options.fromMap(options));
    hadoopProps.forEach(conf::set);
    return conf;
  }

  private static String toHadoopConfKey(String key) {
    if (key.startsWith(HADOOP_PREFIX)) {
      return key.substring(HADOOP_PREFIX.length());
    } else if (key.startsWith(FS_PREFIX) || key.startsWith(DFS_PREFIX)) {
      return key;
    }

    return null;
  }
}
