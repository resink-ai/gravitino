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
package org.apache.gravitino.flink.connector.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class TestGravitinoCatalogManagerRedaction {

  @Test
  void testRedactsSecretValues() {
    Map<String, String> config =
        ImmutableMap.<String, String>builder()
            .put("gravitino.client.auth.type", "jwt")
            .put("gravitino.client.jwt.token", "eyJ.secret.jwt")
            .put("gravitino.client.jwt.tokenFile", "/tokens/alice.jwt")
            .put("gravitino.client.basic.password", "pw")
            .put("gravitino.client.oauth2.credential", "id:secret")
            .put("gravitino.client.request.header.Authorization", "Bearer x")
            .put("gravitino.client.socketTimeoutMs", "3000")
            .build();
    Map<String, String> redacted = GravitinoCatalogManager.redact(config);
    assertEquals("jwt", redacted.get("gravitino.client.auth.type"));
    assertEquals("******", redacted.get("gravitino.client.jwt.token"));
    assertEquals("/tokens/alice.jwt", redacted.get("gravitino.client.jwt.tokenFile"));
    assertEquals("******", redacted.get("gravitino.client.basic.password"));
    assertEquals("******", redacted.get("gravitino.client.oauth2.credential"));
    assertEquals("******", redacted.get("gravitino.client.request.header.Authorization"));
    assertEquals("3000", redacted.get("gravitino.client.socketTimeoutMs"));
  }
}
