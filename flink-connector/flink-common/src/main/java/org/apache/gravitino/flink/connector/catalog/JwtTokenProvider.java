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

import com.google.common.base.Preconditions;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.client.OAuth2TokenProvider;
import org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions;

/**
 * Sends a pre-minted JWT as {@code Authorization: Bearer <jwt>}, with no token server.
 *
 * <p>Set {@code gravitino.client.auth.type=jwt} and exactly one of {@code
 * gravitino.client.jwt.tokenFile} (read on every request, so a rotated token is picked up without
 * reopening the session) or {@code gravitino.client.jwt.token} (inline). The Gravitino server
 * verifies the token with its configured OAuth2 sign key. The token never appears in an error
 * message or in {@link #toString()}.
 */
public class JwtTokenProvider extends OAuth2TokenProvider {

  @Nullable private final String token;
  @Nullable private final String tokenFile;

  private JwtTokenProvider(@Nullable String token, @Nullable String tokenFile) {
    this.token = token;
    this.tokenFile = tokenFile;
  }

  /**
   * Creates a provider from the Gravitino client config of the catalog store.
   *
   * @param config the Gravitino client config, keys starting with {@code gravitino.client.}
   * @return the provider
   */
  public static JwtTokenProvider fromConfig(Map<String, String> config) {
    String token = config.get(GravitinoCatalogStoreFactoryOptions.JWT_TOKEN);
    String tokenFile = config.get(GravitinoCatalogStoreFactoryOptions.JWT_TOKEN_FILE);
    boolean hasToken = StringUtils.isNotBlank(token);
    boolean hasFile = StringUtils.isNotBlank(tokenFile);
    Preconditions.checkArgument(
        hasToken || hasFile,
        "JWT auth needs %s (preferred) or %s",
        GravitinoCatalogStoreFactoryOptions.JWT_TOKEN_FILE,
        GravitinoCatalogStoreFactoryOptions.JWT_TOKEN);
    Preconditions.checkArgument(
        !(hasToken && hasFile),
        "Set only one of %s and %s",
        GravitinoCatalogStoreFactoryOptions.JWT_TOKEN_FILE,
        GravitinoCatalogStoreFactoryOptions.JWT_TOKEN);
    return hasToken
        ? new JwtTokenProvider(token.trim(), null)
        : new JwtTokenProvider(null, tokenFile);
  }

  @Override
  protected String getAccessToken() {
    if (token != null) {
      return token;
    }
    String value;
    try {
      value = new String(Files.readAllBytes(Paths.get(tokenFile)), StandardCharsets.UTF_8).trim();
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot read the JWT file " + tokenFile, e);
    }
    Preconditions.checkState(!value.isEmpty(), "The JWT file %s is empty", tokenFile);
    return value;
  }

  @Override
  public String toString() {
    return token != null
        ? "JwtTokenProvider{token=******}"
        : "JwtTokenProvider{tokenFile=" + tokenFile + "}";
  }
}
