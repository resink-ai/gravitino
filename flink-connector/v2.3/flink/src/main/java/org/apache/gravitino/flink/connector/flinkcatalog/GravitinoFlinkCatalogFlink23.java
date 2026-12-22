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

import org.apache.flink.table.factories.CatalogFactory;
import org.apache.gravitino.flink.connector.utils.CatalogCompat;
import org.apache.gravitino.flink.connector.utils.CatalogCompatFlink23;

/** The Flink 2.3 entry of {@link GravitinoFlinkCatalog}. */
public class GravitinoFlinkCatalogFlink23 extends GravitinoFlinkCatalog {

  /**
   * Creates the catalog.
   *
   * @param context the factory context
   */
  public GravitinoFlinkCatalogFlink23(CatalogFactory.Context context) {
    super(context);
  }

  @Override
  protected CatalogCompat catalogCompat() {
    return CatalogCompatFlink23.INSTANCE;
  }
}
