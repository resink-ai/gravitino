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

import com.google.common.collect.ImmutableSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConstants;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonPropertiesUtils;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;

public class PaimonPropertiesConverter
    implements CatalogPropertiesConverter, SchemaAndTablePropertiesConverter {

  public static final PaimonPropertiesConverter INSTANCE = new PaimonPropertiesConverter();

  // The prefix of Paimon options in a lakehouse-paimon catalog's properties.
  private static final String GRAVITINO_BYPASS_PREFIX = "gravitino.bypass.";

  // The resink fork's properties that name where the hidden secrets are (see PaimonSecrets).
  private static final Set<String> PASS_THROUGH =
      ImmutableSet.of(
          PaimonSecrets.TENANT,
          PaimonSecrets.JDBC_PASSWORD_REF,
          PaimonSecrets.S3_ACCESS_KEY_REF,
          PaimonSecrets.S3_SECRET_KEY_REF);

  private PaimonPropertiesConverter() {}

  @Override
  public String transformPropertyToGravitinoCatalog(String configKey) {
    if (configKey.equalsIgnoreCase(PaimonConstants.METASTORE)) {
      return PaimonConstants.CATALOG_BACKEND;
    }
    if (PASS_THROUGH.contains(configKey)) {
      return configKey;
    }
    return PaimonPropertiesUtils.PAIMON_CATALOG_CONFIG_TO_GRAVITINO.get(configKey);
  }

  @Override
  public String transformPropertyToFlinkCatalog(String configKey) {
    if (configKey.equals(PaimonConstants.CATALOG_BACKEND)) {
      return PaimonConstants.METASTORE;
    }
    // Paimon options the catalog holds for Paimon itself, as the lakehouse-paimon provider passes
    // them (e.g. catalog-key, s3.path.style.access, cache-enabled).
    if (configKey.startsWith(GRAVITINO_BYPASS_PREFIX)
        && configKey.length() > GRAVITINO_BYPASS_PREFIX.length()) {
      return configKey.substring(GRAVITINO_BYPASS_PREFIX.length());
    }
    if (PASS_THROUGH.contains(configKey)) {
      return configKey;
    }
    return PaimonPropertiesUtils.GRAVITINO_CONFIG_TO_PAIMON.get(configKey);
  }

  @Override
  public Map<String, String> toGravitinoTableProperties(Map<String, String> flinkProperties) {
    Map<String, String> properties = new HashMap<>(flinkProperties);
    properties.remove(PaimonConstants.BUCKET_KEY);
    properties.remove(PaimonConstants.BUCKET_NUM);
    return properties;
  }

  @Override
  public Map<String, String> toFlinkTableProperties(
      Map<String, String> flinkCatalogProperties,
      Map<String, String> gravitinoTableProperties,
      ObjectPath tablePath) {
    Map<String, String> properties = new HashMap<>(gravitinoTableProperties);
    // Strip bucket properties from raw table properties; Distribution is the single source
    // of truth and will be merged separately via fromGravitinoDistribution().
    properties.remove(PaimonConstants.BUCKET_KEY);
    properties.remove(PaimonConstants.BUCKET_NUM);
    return properties;
  }

  @Override
  public String getFlinkCatalogType() {
    return GravitinoPaimonCatalogFactoryOptions.IDENTIFIER;
  }
}
