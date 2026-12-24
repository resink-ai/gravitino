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
package org.apache.gravitino.catalog.fluss;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.net.URL;
import java.net.URLClassLoader;
import java.security.Provider;
import java.security.Security;
import org.junit.jupiter.api.Test;

class FlussProvidersTest {

  static final class OwnProvider extends Provider {
    OwnProvider() {
      super("resink-test-provider", "1.0", "installed by the catalog's class loader");
    }
  }

  @Test
  void removesOnlyTheProvidersOfItsOwnClassLoader() throws Exception {
    Security.addProvider(new OwnProvider());
    try (URLClassLoader other = new URLClassLoader(new URL[0])) {
      assertEquals(0, FlussProviders.removeOwn(other));
    }
    assertNotNull(Security.getProvider("resink-test-provider"));
    int jdk = Security.getProviders().length;

    assertEquals(1, FlussProviders.removeOwn(OwnProvider.class.getClassLoader()));

    assertNull(Security.getProvider("resink-test-provider"));
    assertEquals(jdk - 1, Security.getProviders().length, "the JDK's providers stay");
  }
}
