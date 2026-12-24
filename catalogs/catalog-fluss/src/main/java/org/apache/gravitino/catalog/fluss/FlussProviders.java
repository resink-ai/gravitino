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

import java.security.Provider;
import java.security.Security;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The Fluss client installs its SASL PLAIN provider ({@code PlainSaslServerProvider}) in the
 * JVM-wide {@link Security} list the first time it authenticates. Installed by a catalog's class
 * loader, the provider keeps that loader, and every class of the Fluss client, in Metaspace after
 * the catalog is dropped. Gravitino's own class loader cleanup is not on this provider's class
 * path, so the provider removes what its loader installed itself when the catalog closes.
 */
final class FlussProviders {

  private static final Logger LOG = LoggerFactory.getLogger(FlussProviders.class);

  private FlussProviders() {}

  /** Removes the security providers defined by {@code loader}; returns how many. */
  static int removeOwn(ClassLoader loader) {
    int removed = 0;
    for (Provider p : Security.getProviders()) {
      if (p.getClass().getClassLoader() == loader) {
        Security.removeProvider(p.getName());
        removed++;
        LOG.info("Removed security provider {} of a closed Fluss catalog", p.getName());
      }
    }
    return removed;
  }
}
