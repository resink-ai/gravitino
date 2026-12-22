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
package org.apache.gravitino.flink.connector.flinkcatalog;

import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;

/**
 * The {@code flink} provider has no catalog settings; table properties are the connector options,
 * kept verbatim (the defaults of {@link SchemaAndTablePropertiesConverter}).
 */
public class FlinkCatalogPropertiesConverter
    implements CatalogPropertiesConverter, SchemaAndTablePropertiesConverter {

  /** Shared instance. */
  public static final FlinkCatalogPropertiesConverter INSTANCE =
      new FlinkCatalogPropertiesConverter();

  private FlinkCatalogPropertiesConverter() {}

  @Override
  public String transformPropertyToGravitinoCatalog(String configKey) {
    return null;
  }

  @Override
  public String transformPropertyToFlinkCatalog(String configKey) {
    return null;
  }

  @Override
  public String getFlinkCatalogType() {
    return GravitinoFlinkCatalogFactory.IDENTIFIER;
  }
}
