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

import java.util.List;
import java.util.ServiceLoader;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.flink.table.factories.Factory;
import org.apache.gravitino.flink.connector.catalog.BaseCatalogFactory;
import org.junit.jupiter.api.Test;

/** The Flink 2.3 connector maps the Gravitino provider {@code fluss} to the pass-through. */
public class TestFlussProviderMappingFlink23 {

  @Test
  void testFlussProviderHasExactlyOneFactory() {
    List<Factory> matches =
        StreamSupport.stream(ServiceLoader.load(Factory.class).spliterator(), false)
            .filter(f -> f instanceof BaseCatalogFactory)
            .filter(f -> "fluss".equals(((BaseCatalogFactory) f).gravitinoCatalogProvider()))
            .collect(Collectors.toList());
    assertEquals(1, matches.size(), matches.toString());
    assertEquals(GravitinoFlussCatalogFactory.class, matches.get(0).getClass());
  }
}
