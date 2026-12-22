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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestJwtTokenProvider {

  private static final String TOKEN = "eyJhbGciOiJSUzI1NiJ9.e30.c2ln";

  @TempDir Path tempDir;

  @Test
  void testInlineToken() {
    JwtTokenProvider provider = JwtTokenProvider.fromConfig(config(TOKEN, null));
    assertEquals("Bearer " + TOKEN, tokenData(provider));
  }

  @Test
  void testTokenFileIsReadOnEveryRequest() throws Exception {
    Path file = tempDir.resolve("alice.jwt");
    Files.write(file, (TOKEN + "\n").getBytes(StandardCharsets.UTF_8));
    JwtTokenProvider provider = JwtTokenProvider.fromConfig(config(null, file.toString()));
    assertEquals("Bearer " + TOKEN, tokenData(provider));

    Files.write(file, "rotated".getBytes(StandardCharsets.UTF_8));
    assertEquals("Bearer rotated", tokenData(provider));
  }

  @Test
  void testMissingTokenFileNamesThePath() {
    String missing = tempDir.resolve("missing.jwt").toString();
    JwtTokenProvider provider = JwtTokenProvider.fromConfig(config(null, missing));
    UncheckedIOException e = assertThrows(UncheckedIOException.class, provider::getTokenData);
    assertTrue(e.getMessage().contains(missing));
  }

  @Test
  void testEmptyTokenFileIsRejected() throws Exception {
    Path file = tempDir.resolve("empty.jwt");
    Files.write(file, "  \n".getBytes(StandardCharsets.UTF_8));
    JwtTokenProvider provider = JwtTokenProvider.fromConfig(config(null, file.toString()));
    IllegalStateException e = assertThrows(IllegalStateException.class, provider::getTokenData);
    assertTrue(e.getMessage().contains(file.toString()));
  }

  @Test
  void testNeitherTokenNorFile() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> JwtTokenProvider.fromConfig(config(null, null)));
    assertTrue(e.getMessage().contains(GravitinoCatalogStoreFactoryOptions.JWT_TOKEN_FILE));
  }

  @Test
  void testBothTokenAndFileIsRejectedWithoutPrintingTheToken() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> JwtTokenProvider.fromConfig(config(TOKEN, "/tokens/alice.jwt")));
    assertFalse(e.getMessage().contains(TOKEN));
  }

  @Test
  void testToStringHidesInlineToken() {
    JwtTokenProvider provider = JwtTokenProvider.fromConfig(config(TOKEN, null));
    assertFalse(provider.toString().contains(TOKEN));
  }

  private static Map<String, String> config(String token, String tokenFile) {
    Map<String, String> config = new HashMap<>();
    config.put(GravitinoCatalogStoreFactoryOptions.AUTH_TYPE, "jwt");
    if (token != null) {
      config.put(GravitinoCatalogStoreFactoryOptions.JWT_TOKEN, token);
    }
    if (tokenFile != null) {
      config.put(GravitinoCatalogStoreFactoryOptions.JWT_TOKEN_FILE, tokenFile);
    }
    return config;
  }

  private static String tokenData(JwtTokenProvider provider) {
    return new String(provider.getTokenData(), StandardCharsets.UTF_8);
  }
}
