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

import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.DelegatingConfiguration;
import org.apache.flink.table.catalog.CommonCatalogOptions;
import org.apache.flink.table.factories.CatalogStoreFactory;
import org.apache.flink.table.factories.FactoryUtil;

/**
 * Builds a {@link CatalogStoreFactory.Context} the way Flink does for {@code
 * table.catalog-store.kind}. Flink 1.x has this as {@code TableFactoryUtil
 * .buildCatalogStoreFactoryContext}; Flink 2.3 moved it to {@code ApiFactoryUtil}. Tests shared by
 * every Flink version use this instead.
 */
public final class CatalogStoreContexts {

  private CatalogStoreContexts() {}

  public static CatalogStoreFactory.Context build(
      Configuration configuration, ClassLoader classLoader) {
    String kind = configuration.get(CommonCatalogOptions.TABLE_CATALOG_STORE_KIND);
    String prefix = CommonCatalogOptions.TABLE_CATALOG_STORE_OPTION_PREFIX + kind + ".";
    Map<String, String> options = new DelegatingConfiguration(configuration, prefix).toMap();
    return new FactoryUtil.DefaultCatalogStoreContext(options, configuration, classLoader);
  }
}
