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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;

/**
 * Secrets the resink platform mounts for Flink, one file per secret: the value of the reference
 * {@code <ref>} is the content of {@code <secrets dir>/<ref>}, trimmed. The secrets directory is
 * the system property {@value #SECRETS_DIR_PROPERTY}, else the environment variable {@value
 * #SECRETS_DIR_ENV}, else {@value #DEFAULT_SECRETS_DIR}; the same rule as the {@code fluss}
 * provider's {@code FlussSecrets}.
 *
 * <p>Errors name the reference and never contain a secret's content.
 */
public final class ResinkSecrets {

  /** Environment variable naming the secrets directory. */
  public static final String SECRETS_DIR_ENV = "RESINK_SECRETS_DIR";

  /** System property that overrides {@link #SECRETS_DIR_ENV}. */
  public static final String SECRETS_DIR_PROPERTY = "resink.secrets.dir";

  /** The secrets directory when neither the property nor the variable is set. */
  public static final String DEFAULT_SECRETS_DIR = "/run/secrets/resink";

  // A flat file name: no path separators and no dots, so a reference cannot leave the directory.
  private static final Pattern REF = Pattern.compile("[A-Za-z0-9_-]{1,100}");

  private ResinkSecrets() {}

  /**
   * Returns the secrets directory of this JVM.
   *
   * @return the directory named by the property, the variable, or the default
   */
  public static Path secretsDir() {
    String dir = System.getProperty(SECRETS_DIR_PROPERTY);
    if (StringUtils.isEmpty(dir)) {
      dir = System.getenv(SECRETS_DIR_ENV);
    }
    return Paths.get(StringUtils.isEmpty(dir) ? DEFAULT_SECRETS_DIR : dir);
  }

  /**
   * Reads the secret a reference names.
   *
   * @param dir the secrets directory
   * @param ref the reference, a plain file name of letters, digits, '_' and '-'
   * @param option the option the secret is for, named in error messages
   * @return the secret, trimmed
   * @throws IllegalArgumentException if the reference is not a plain name
   * @throws IllegalStateException if the file cannot be read
   */
  public static String read(Path dir, String ref, String option) {
    if (ref == null || !REF.matcher(ref).matches()) {
      throw new IllegalArgumentException(
          "the secret reference for "
              + option
              + " must be a plain name of letters, digits, '_' and '-'");
    }
    try {
      return new String(Files.readAllBytes(dir.resolve(ref)), StandardCharsets.UTF_8).trim();
    } catch (IOException e) {
      throw new IllegalStateException(
          "the secret '"
              + ref
              + "' for "
              + option
              + " cannot be read from the secrets directory (is the reference right and the file"
              + " mounted?)");
    }
  }
}
