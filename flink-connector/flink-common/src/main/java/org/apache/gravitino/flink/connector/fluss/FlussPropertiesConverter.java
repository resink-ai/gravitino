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

import com.google.common.collect.ImmutableSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.apache.flink.table.catalog.CommonCatalogOptions;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;

/**
 * Maps a Gravitino {@code fluss} catalog to the options of {@link GravitinoFlussCatalogFactory}.
 * Only the connection settings cross over; the password stays a reference, resolved when the Flink
 * catalog is created.
 */
public class FlussPropertiesConverter implements CatalogPropertiesConverter {

  /** The shared instance. */
  public static final FlussPropertiesConverter INSTANCE = new FlussPropertiesConverter();

  /** Fluss coordinator address(es). */
  public static final String BOOTSTRAP_SERVERS = "bootstrap.servers";

  /** PLAINTEXT or SASL. */
  public static final String SECURITY_PROTOCOL = "client.security.protocol";

  /** The SASL mechanism. */
  public static final String SASL_MECHANISM = "client.security.sasl.mechanism";

  /** The SASL user. */
  public static final String SASL_USERNAME = "client.security.sasl.username";

  /** Name of the secret file that holds the SASL password. */
  public static final String SASL_PASSWORD_REF = "client.security.sasl.password.ref";

  /** The tenant that owns the catalog; the user and the secret follow from it. */
  public static final String TENANT = "resink.tenant";

  private static final Set<String> KEPT =
      ImmutableSet.of(
          BOOTSTRAP_SERVERS,
          SECURITY_PROTOCOL,
          SASL_MECHANISM,
          SASL_USERNAME,
          SASL_PASSWORD_REF,
          TENANT);

  private FlussPropertiesConverter() {}

  /**
   * Keeps the connection settings and sets the Flink catalog type. Everything else (lake options,
   * platform markers) is dropped: lake reads stay on the per-session path.
   */
  @Override
  public Map<String, String> toFlinkCatalogProperties(Map<String, String> gravitinoProperties) {
    Map<String, String> flink = new HashMap<>();
    gravitinoProperties.forEach(
        (key, value) -> {
          if (KEPT.contains(key)) {
            flink.put(key, value);
          }
        });
    flink.put(CommonCatalogOptions.CATALOG_TYPE.key(), getFlinkCatalogType());
    return flink;
  }

  @Override
  public String transformPropertyToGravitinoCatalog(String configKey) {
    return configKey;
  }

  @Override
  public String transformPropertyToFlinkCatalog(String configKey) {
    return configKey;
  }

  @Override
  public String getFlinkCatalogType() {
    return GravitinoFlussCatalogFactory.IDENTIFIER;
  }
}
