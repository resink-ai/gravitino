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
package org.apache.gravitino.catalog.lakehouse.paimon.utils;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import java.io.Closeable;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.apache.gravitino.utils.ClassLoaderResourceCleanerUtils;
import org.apache.paimon.plugin.PluginLoader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Releases the class loaders of Paimon's file system plugins when a catalog closes.
 *
 * <p>Paimon loads an object store's file system (paimon-s3, paimon-oss) through a {@link
 * PluginLoader}: a class loader of its own, kept in a static field of the loader class (for example
 * {@code S3Loader.loader}), which holds a full copy of Hadoop's S3A and the AWS SDK. Its file IO
 * keeps every {@code S3AFileSystem} in a static cache of that plugin loader, and those file systems
 * start threads: the AWS SDK's connection reaper, Hadoop's statistics cleaner, the metrics timer of
 * {@code s3a-file-system}, the {@code MutableQuantiles} scheduler and the SDK's progress listener
 * executor. Each thread's context class loader is the plugin loader, and the plugin loader refers
 * to its owner, the catalog's class loader. Gravitino's cleanup on close only looks at the
 * catalog's class loader, so the plugin loader and with it the whole catalog stayed in Metaspace
 * after the catalog was dropped, disabled or evicted from the cache: about 15 MB for each catalog
 * instance.
 *
 * <p>Releasing a plugin loader closes the cached file systems (which stops the metrics timer and
 * the transfer pools), stops the AWS SDK's static threads, runs Gravitino's class loader cleanup on
 * the plugin loader (threads, thread locals, shutdown hooks, Hadoop statics) and clears the static
 * field, so a later use in the same class loader starts a fresh plugin. The plugin loader itself is
 * not closed: its class path is a nested jar URL served from the JVM-wide jar cache, shared with
 * the plugin loaders of the other catalogs. With nothing left referring to it, it is collected.
 */
public final class PaimonPluginLoaders {

  private static final Logger LOG = LoggerFactory.getLogger(PaimonPluginLoaders.class);

  /** Paimon's plugin loader classes and the file IO class with the static file system cache. */
  @VisibleForTesting
  static final Map<String, String> LOADERS =
      ImmutableMap.of(
          "org.apache.paimon.s3.S3Loader", "org.apache.paimon.s3.S3FileIO",
          "org.apache.paimon.oss.OSSLoader", "org.apache.paimon.oss.OSSFileIO");

  private PaimonPluginLoaders() {}

  /**
   * Releases every Paimon plugin loader whose loader class was defined by {@code owner}.
   *
   * @param owner the catalog's class loader
   * @return the plugin class loaders that were released
   */
  public static List<ClassLoader> release(ClassLoader owner) {
    List<ClassLoader> released = new ArrayList<>();
    for (Map.Entry<String, String> e : LOADERS.entrySet()) {
      try {
        ClassLoader plugin = release(owner, e.getKey(), e.getValue());
        if (plugin != null) {
          released.add(plugin);
        }
      } catch (Throwable t) {
        LOG.warn("Failed to release the Paimon plugin loader of {}", e.getKey(), t);
      }
    }
    return released;
  }

  @VisibleForTesting
  static ClassLoader release(ClassLoader owner, String loaderClassName, String fileIoClassName)
      throws Exception {
    Class<?> loaderClass;
    try {
      loaderClass = Class.forName(loaderClassName, false, owner);
    } catch (ClassNotFoundException e) {
      return null; // this plugin is not on the catalog's class path
    }
    if (loaderClass.getClassLoader() != owner) {
      return null; // shared with other catalogs: not this catalog's to release
    }
    Field field = pluginLoaderField(loaderClass);
    if (field == null) {
      return null;
    }
    PluginLoader pluginLoader;
    synchronized (loaderClass) { // the lock of the static synchronized getLoader()
      pluginLoader = (PluginLoader) field.get(null);
      field.set(null, null);
    }
    if (pluginLoader == null) {
      return null; // the plugin was never used
    }
    ClassLoader plugin = pluginLoader.submoduleClassLoader();
    closeFileSystems(plugin, fileIoClassName);
    stopAwsSdkThreads(plugin);
    ClassLoaderResourceCleanerUtils.closeClassLoaderResource(plugin);
    // Not closed: its class path (paimon-s3.jar!/paimon-plugin-s3/) is served from the JVM-wide
    // jar cache that every catalog's plugin loader shares, and closing it would close that jar
    // under a read of another catalog. Unreferenced, it is collected.
    LOG.info("Released the Paimon plugin class loader of {}", loaderClassName);
    return plugin;
  }

  /** Closes and forgets the file systems in the plugin's static file system cache. */
  @VisibleForTesting
  static int closeFileSystems(ClassLoader plugin, String fileIoClassName) throws Exception {
    Class<?> fileIo;
    try {
      fileIo = Class.forName(fileIoClassName, false, plugin);
    } catch (ClassNotFoundException e) {
      return 0;
    }
    Field cache;
    try {
      cache = fileIo.getDeclaredField("CACHE");
    } catch (NoSuchFieldException e) {
      LOG.debug("{} has no file system cache", fileIoClassName);
      return 0;
    }
    if (!Modifier.isStatic(cache.getModifiers()) || !Map.class.isAssignableFrom(cache.getType())) {
      return 0;
    }
    cache.setAccessible(true);
    Map<?, ?> fileSystems = (Map<?, ?>) cache.get(null);
    if (fileSystems == null) {
      return 0;
    }
    int closed = 0;
    for (Object fs : new ArrayList<>(fileSystems.values())) {
      if (fs instanceof Closeable) {
        try {
          ((Closeable) fs).close();
          closed++;
        } catch (Exception e) {
          LOG.warn("Failed to close a file system of {}", fileIoClassName, e);
        }
      }
    }
    fileSystems.clear();
    return closed;
  }

  /**
   * Stops the threads the plugin's AWS SDK (v1, used by S3A) keeps in statics. They ignore an
   * interrupt, so Gravitino's thread cleanup cannot stop them: the progress listener executor
   * ({@code java-sdk-progress-listener-callback-thread}, started by the first upload) and the idle
   * connection reaper.
   */
  @VisibleForTesting
  static void stopAwsSdkThreads(ClassLoader plugin) {
    invokeStatic(plugin, "com.amazonaws.event.SDKProgressPublisher", "shutdown", true);
    invokeStatic(plugin, "com.amazonaws.http.IdleConnectionReaper", "shutdown");
  }

  private static void invokeStatic(
      ClassLoader plugin, String className, String method, Object... args) {
    try {
      Class<?> c = Class.forName(className, false, plugin);
      if (c.getClassLoader() != plugin) {
        return; // not the plugin's own copy
      }
      MethodUtils.invokeStaticMethod(c, method, args);
    } catch (ClassNotFoundException e) {
      // the plugin has no AWS SDK
    } catch (Exception | LinkageError e) {
      LOG.warn("Failed to call {}.{} in a Paimon plugin", className, method, e);
    }
  }

  private static Field pluginLoaderField(Class<?> loaderClass) {
    for (Field f : loaderClass.getDeclaredFields()) {
      if (Modifier.isStatic(f.getModifiers())
          && !Modifier.isFinal(f.getModifiers())
          && PluginLoader.class.isAssignableFrom(f.getType())) {
        f.setAccessible(true);
        return f;
      }
    }
    return null;
  }
}
