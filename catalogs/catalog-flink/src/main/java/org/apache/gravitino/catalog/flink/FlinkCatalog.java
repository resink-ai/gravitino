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
package org.apache.gravitino.catalog.flink;

import java.util.Collections;
import java.util.Map;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.BaseCatalogPropertiesMetadata;
import org.apache.gravitino.connector.BasePropertiesMetadata;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.connector.capability.CapabilityResult;

/**
 * The {@code flink} provider (resink fork): a catalog for Flink's own objects, connector tables
 * (datagen, Kafka, ...) and views. There is no outside system: schemas, tables and views live in
 * Gravitino's entity store, like the stock generic lakehouse catalog.
 */
public class FlinkCatalog extends BaseCatalog<FlinkCatalog> {

  private static final PropertiesMetadata CATALOG_PROPERTIES =
      new BaseCatalogPropertiesMetadata() {
        @Override
        protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
          return Collections.emptyMap();
        }
      };

  /** Any key is accepted: a table's properties are its Flink connector options. */
  private static final PropertiesMetadata FREE_PROPERTIES =
      new BasePropertiesMetadata() {
        @Override
        protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
          return Collections.emptyMap();
        }
      };

  @Override
  public String shortName() {
    return "flink";
  }

  @Override
  protected CatalogOperations newOps(Map<String, String> config) {
    return new FlinkCatalogOperations();
  }

  @Override
  public Capability newCapability() {
    return new Capability() {
      @Override
      public CapabilityResult managedStorage(Scope scope) {
        return scope == Scope.SCHEMA || scope == Scope.TABLE || scope == Scope.VIEW
            ? CapabilityResult.SUPPORTED
            : CapabilityResult.unsupported("flink catalog stores no " + scope);
      }
    };
  }

  @Override
  public PropertiesMetadata catalogPropertiesMetadata() {
    return CATALOG_PROPERTIES;
  }

  @Override
  public PropertiesMetadata schemaPropertiesMetadata() {
    return FREE_PROPERTIES;
  }

  @Override
  public PropertiesMetadata tablePropertiesMetadata() {
    return FREE_PROPERTIES;
  }
}
