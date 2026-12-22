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

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.CommonCatalogOptions;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.gravitino.flink.connector.CatalogPropertiesConverter;
import org.apache.gravitino.flink.connector.DefaultPartitionConverter;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.catalog.BaseCatalogFactory;
import org.apache.gravitino.flink.connector.utils.FactoryUtils;
import org.apache.gravitino.flink.connector.utils.PropertyUtils;

/**
 * Pass-through for the resink fork's {@code fluss} provider: the Flink catalog is Fluss's own
 * ({@code type=fluss}), with no Gravitino wrapper, so tables come from the Fluss coordinator as
 * before.
 *
 * <p>The Gravitino catalog stores only a password reference. The password is the content of the
 * file {@code <secrets dir>/<ref>}, read each time a Flink catalog is created, with the provider's
 * rule ({@code FlussSecrets} and {@code FlussIdentity} in {@code catalog-fluss}): with {@code
 * resink.tenant} set, the user is the tenant and the reference is {@code fluss_<tenant>}; without
 * it, {@code client.security.sasl.username} and {@code client.security.sasl.password.ref}. The
 * secrets directory is {@code RESINK_SECRETS_DIR} (default {@code /run/secrets/resink}). The
 * password is never stored, logged or put in an error message.
 */
public class GravitinoFlussCatalogFactory implements BaseCatalogFactory {

  /** The Flink catalog type of this factory. */
  public static final String IDENTIFIER = "gravitino-fluss";

  /** Environment variable naming the secrets directory, as for the provider. */
  public static final String SECRETS_DIR_ENV = "RESINK_SECRETS_DIR";

  /** System property that overrides {@link #SECRETS_DIR_ENV}. */
  public static final String SECRETS_DIR_PROPERTY = "resink.secrets.dir";

  /** The secrets directory when neither the property nor the variable is set. */
  public static final String DEFAULT_SECRETS_DIR = "/run/secrets/resink";

  private static final String FLUSS_TYPE = "fluss";
  private static final String SASL_PASSWORD = "client.security.sasl.password";
  private static final String SASL_JAAS = "client.security.sasl.jaas.config";
  private static final String REF_PREFIX = "fluss_";
  // A flat file name: no path separators and no dots, so a reference cannot leave the directory.
  private static final Pattern REF = Pattern.compile("[A-Za-z0-9_-]{1,100}");

  @Override
  public Catalog createCatalog(Context context) {
    FactoryUtils.createCatalogFactoryHelper(this, context);
    Map<String, String> fluss = flussOptions(context.getOptions(), secretsDir());
    return FactoryUtil.createCatalog(
        context.getName(), fluss, context.getConfiguration(), context.getClassLoader());
  }

  /**
   * Builds the options of Fluss's own Flink catalog from this factory's options.
   *
   * @param options this factory's options
   * @param secretsDir the secrets directory
   * @return the options for {@code type=fluss}, with the password resolved
   */
  @VisibleForTesting
  static Map<String, String> flussOptions(Map<String, String> options, Path secretsDir) {
    Map<String, String> conf = PropertyUtils.withoutInternalOptions(options);
    if (conf.containsKey(SASL_PASSWORD) || conf.containsKey(SASL_JAAS)) {
      throw new IllegalArgumentException(
          "A Fluss password must come from "
              + FlussPropertiesConverter.SASL_PASSWORD_REF
              + ", not from the catalog options");
    }
    String tenant = conf.remove(FlussPropertiesConverter.TENANT);
    String user = conf.remove(FlussPropertiesConverter.SASL_USERNAME);
    String ref = conf.remove(FlussPropertiesConverter.SASL_PASSWORD_REF);
    if (StringUtils.isNotEmpty(tenant)) {
      user = tenant;
      ref = REF_PREFIX + tenant;
    }
    Map<String, String> fluss = new HashMap<>(conf);
    fluss.put(CommonCatalogOptions.CATALOG_TYPE.key(), FLUSS_TYPE);
    if (user != null) {
      fluss.put(FlussPropertiesConverter.SASL_USERNAME, user);
    }
    if (ref != null) {
      fluss.put(SASL_PASSWORD, resolve(secretsDir, ref));
    }
    return fluss;
  }

  private static Path secretsDir() {
    String dir = System.getProperty(SECRETS_DIR_PROPERTY);
    if (StringUtils.isEmpty(dir)) {
      dir = System.getenv(SECRETS_DIR_ENV);
    }
    return Paths.get(StringUtils.isEmpty(dir) ? DEFAULT_SECRETS_DIR : dir);
  }

  // The password named by the reference. The error never contains the content of a secret.
  private static String resolve(Path dir, String ref) {
    if (!REF.matcher(ref).matches()) {
      throw new IllegalArgumentException(
          FlussPropertiesConverter.SASL_PASSWORD_REF
              + " must be a plain name of letters, digits, '_' and '-'");
    }
    try {
      return new String(Files.readAllBytes(dir.resolve(ref)), StandardCharsets.UTF_8).trim();
    } catch (IOException e) {
      throw new IllegalStateException(
          "the secret '" + ref + "' cannot be read (is the reference right and the file mounted?)");
    }
  }

  @Override
  public String factoryIdentifier() {
    return IDENTIFIER;
  }

  @Override
  public Set<ConfigOption<?>> requiredOptions() {
    return Collections.emptySet();
  }

  @Override
  public Set<ConfigOption<?>> optionalOptions() {
    return Collections.emptySet();
  }

  @Override
  public String gravitinoCatalogProvider() {
    return "fluss";
  }

  @Override
  public org.apache.gravitino.Catalog.Type gravitinoCatalogType() {
    return org.apache.gravitino.Catalog.Type.RELATIONAL;
  }

  @Override
  public CatalogPropertiesConverter catalogPropertiesConverter() {
    return FlussPropertiesConverter.INSTANCE;
  }

  @Override
  public PartitionConverter partitionConverter() {
    return DefaultPartitionConverter.INSTANCE;
  }
}
