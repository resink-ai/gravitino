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
package org.apache.gravitino.flink.connector.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.catalog.CatalogDescriptor;
import org.apache.flink.table.catalog.CatalogStore;
import org.apache.gravitino.flink.connector.catalog.BaseCatalog;
import org.apache.gravitino.flink.connector.catalog.GravitinoCatalogManager;
import org.apache.gravitino.flink.connector.utils.CatalogStoreContexts;
import org.apache.gravitino.flink.connector.utils.FakeExternalCatalogFactory;
import org.apache.gravitino.flink.connector.utils.FakeGravitinoServer;
import org.apache.gravitino.flink.connector.utils.PropertyUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A shared SQL Gateway opens one catalog store per session in one JVM. Each store must sign in as
 * its own session's identity, and closing one must leave the others working.
 */
public class TestGravitinoCatalogStoreIdentities {

  private final List<GravitinoCatalogStoreFactory> opened = new ArrayList<>();
  private FakeGravitinoServer server;

  @BeforeEach
  void startServer() throws Exception {
    server =
        new FakeGravitinoServer()
            .grant("alice-jwt", "ice_a", "paimon_a")
            .grant("bob-jwt", "paimon_b");
  }

  @AfterEach
  void closeAll() {
    // close() is idempotent; closing here keeps a failed test from leaking open managers.
    opened.forEach(GravitinoCatalogStoreFactory::close);
    server.close();
  }

  @Test
  void testTwoIdentitiesOpenAtOnce() {
    GravitinoCatalogStoreFactory alice = open("alice-jwt");
    GravitinoCatalogStoreFactory bob = open("bob-jwt");
    try {
      CatalogStore aliceStore = alice.createCatalogStore();
      CatalogStore bobStore = bob.createCatalogStore();

      assertEquals(Set.of("ice_a", "paimon_a"), aliceStore.listCatalogs());
      assertEquals(Set.of("paimon_b"), bobStore.listCatalogs());
      // Bob may not use Alice's catalog: it counts as missing.
      assertFalse(bobStore.getCatalog("paimon_a").isPresent());

      // A catalog loaded through a store is bound to that store's client.
      CatalogDescriptor aliceCatalog = aliceStore.getCatalog("paimon_a").get();
      CatalogDescriptor bobCatalog = bobStore.getCatalog("paimon_b").get();
      GravitinoCatalogManager aliceManager = managerOf(aliceCatalog);
      GravitinoCatalogManager bobManager = managerOf(bobCatalog);
      assertNotEquals(aliceManager, bobManager);
      assertEquals(Set.of("ice_a", "paimon_a"), aliceManager.listCatalogs());
      assertEquals(Set.of("paimon_b"), bobManager.listCatalogs());
    } finally {
      alice.close();
      bob.close();
    }
  }

  @Test
  void testClosingOneSessionLeavesTheOthersWorking() {
    GravitinoCatalogStoreFactory first = open("alice-jwt");
    GravitinoCatalogStoreFactory second = open("alice-jwt");
    GravitinoCatalogStoreFactory bob = open("bob-jwt");
    try {
      CatalogDescriptor secondCatalog = second.createCatalogStore().getCatalog("ice_a").get();
      CatalogDescriptor bobCatalog = bob.createCatalogStore().getCatalog("paimon_b").get();

      first.close();

      assertEquals(Set.of("ice_a", "paimon_a"), second.createCatalogStore().listCatalogs());
      assertEquals(Set.of("ice_a", "paimon_a"), managerOf(secondCatalog).listCatalogs());
      assertEquals(Set.of("paimon_b"), bob.createCatalogStore().listCatalogs());
      assertEquals(Set.of("paimon_b"), managerOf(bobCatalog).listCatalogs());
    } finally {
      second.close();
      bob.close();
    }
  }

  @Test
  void testCatalogOfAClosedStoreFailsClearly() {
    GravitinoCatalogStoreFactory alice = open("alice-jwt");
    CatalogDescriptor catalog = alice.createCatalogStore().getCatalog("ice_a").get();
    alice.close();
    IllegalStateException e = assertThrows(IllegalStateException.class, () -> managerOf(catalog));
    assertTrue(e.getMessage().contains("closed"), e.getMessage());
  }

  @Test
  void testWithoutTheBindingTheOnlyOpenStoreIsUsed() {
    GravitinoCatalogStoreFactory alice = open("alice-jwt");
    try {
      // CREATE CATALOG builds the catalog from the user's options before the store sees it.
      assertSame(
          managerOf(alice.createCatalogStore().getCatalog("ice_a").get()),
          BaseCatalog.catalogManager(Map.of("type", FakeExternalCatalogFactory.IDENTIFIER)));
    } finally {
      alice.close();
    }
    GravitinoCatalogStoreFactory one = open("alice-jwt");
    GravitinoCatalogStoreFactory two = open("bob-jwt");
    try {
      assertThrows(
          IllegalStateException.class,
          () -> BaseCatalog.catalogManager(Map.of("type", FakeExternalCatalogFactory.IDENTIFIER)));
    } finally {
      one.close();
      two.close();
    }
  }

  @Test
  void testStoredCatalogDoesNotKeepTheBinding() {
    GravitinoCatalogStoreFactory alice = open("alice-jwt");
    try {
      CatalogDescriptor catalog = alice.createCatalogStore().getCatalog("ice_a").get();
      Map<String, String> stored =
          PropertyUtils.withoutInternalOptions(catalog.getConfiguration().toMap());
      assertFalse(stored.containsKey(GravitinoCatalogManager.MANAGER_ID_OPTION));
    } finally {
      alice.close();
    }
  }

  private static GravitinoCatalogManager managerOf(CatalogDescriptor descriptor) {
    return BaseCatalog.catalogManager(descriptor.getConfiguration().toMap());
  }

  private GravitinoCatalogStoreFactory open(String token) {
    Configuration conf = new Configuration();
    String prefix = "table.catalog-store.gravitino.gravitino.";
    conf.setString("table.catalog-store.kind", "gravitino");
    conf.setString(prefix + "uri", server.uri());
    conf.setString(prefix + "metalake", "lake");
    conf.setString(prefix + "client.auth.type", "jwt");
    conf.setString(prefix + "client.jwt.token", token);
    GravitinoCatalogStoreFactory factory = new GravitinoCatalogStoreFactory();
    factory.open(CatalogStoreContexts.build(conf, getClass().getClassLoader()));
    opened.add(factory);
    return factory;
  }
}
