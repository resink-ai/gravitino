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
package org.apache.gravitino.flink.connector.utils;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

/**
 * A minimal Gravitino REST server for unit tests. Each bearer token is one identity, and an
 * identity sees only the catalogs granted to it (others answer 403, like Gravitino with
 * authorization on). Every catalog has the provider of {@link FakeExternalCatalogFactory}.
 */
public final class FakeGravitinoServer implements AutoCloseable {

  private static final String METALAKE_PREFIX = "/api/metalakes/";

  private final HttpServer server;
  private final Map<String, List<String>> catalogsByToken = new ConcurrentHashMap<>();
  private final List<String> seenAuthorizations = new CopyOnWriteArrayList<>();

  public FakeGravitinoServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", this::handle);
    server.start();
  }

  /** Grants catalogs to the identity signed in with this token. */
  public FakeGravitinoServer grant(String token, String... catalogs) {
    catalogsByToken.put(token, List.of(catalogs));
    return this;
  }

  public String uri() {
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }

  /** The Authorization header of every request, in order. */
  public List<String> seenAuthorizations() {
    return seenAuthorizations;
  }

  @Override
  public void close() {
    server.stop(0);
  }

  private void handle(HttpExchange exchange) throws IOException {
    try {
      String auth = exchange.getRequestHeaders().getFirst("Authorization");
      String path = exchange.getRequestURI().getPath();
      if (path.equals("/api/version")) {
        send(
            exchange,
            200,
            "{\"code\":0,\"version\":{\"version\":\"1.3.1\",\"compileDate\":\"test\","
                + "\"gitCommit\":\"test\"}}");
        return;
      }
      seenAuthorizations.add(String.valueOf(auth));
      String token = auth != null && auth.startsWith("Bearer ") ? auth.substring(7) : null;
      List<String> granted = token == null ? null : catalogsByToken.get(token);
      if (granted == null) {
        send(
            exchange, 401, "{\"code\":1011,\"type\":\"UnauthorizedException\",\"message\":\"no\"}");
        return;
      }
      String rest = path.substring(METALAKE_PREFIX.length());
      String[] parts = rest.split("/");
      String metalake = parts[0];
      if (parts.length == 1) {
        send(
            exchange,
            200,
            "{\"code\":0,\"metalake\":{\"name\":\""
                + metalake
                + "\",\"audit\":{\"creator\":\"admin\",\"createTime\":\"2026-01-01T00:00:00Z\"}}}");
      } else if (parts.length == 2 && parts[1].equals("catalogs")) {
        String identifiers =
            granted.stream()
                .map(c -> "{\"namespace\":[\"" + metalake + "\"],\"name\":\"" + c + "\"}")
                .collect(Collectors.joining(","));
        send(exchange, 200, "{\"code\":0,\"identifiers\":[" + identifiers + "]}");
      } else if (parts.length == 3 && parts[1].equals("catalogs")) {
        String catalog = parts[2];
        if (!granted.contains(catalog)) {
          send(
              exchange,
              403,
              "{\"code\":1008,\"type\":\"ForbiddenException\",\"message\":\"not authorized\"}");
          return;
        }
        send(
            exchange,
            200,
            "{\"code\":0,\"catalog\":{\"name\":\""
                + catalog
                + "\",\"type\":\"relational\",\"provider\":\"fake-external\","
                + "\"properties\":{},"
                + "\"audit\":{\"creator\":\"admin\",\"createTime\":\"2026-01-01T00:00:00Z\"}}}");
      } else {
        send(exchange, 404, "{\"code\":1003,\"type\":\"NotFoundException\",\"message\":\"x\"}");
      }
    } finally {
      exchange.close();
    }
  }

  private static void send(HttpExchange exchange, int status, String body) throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().set("Content-Type", "application/json");
    exchange.sendResponseHeaders(status, bytes.length);
    exchange.getResponseBody().write(bytes);
  }
}
