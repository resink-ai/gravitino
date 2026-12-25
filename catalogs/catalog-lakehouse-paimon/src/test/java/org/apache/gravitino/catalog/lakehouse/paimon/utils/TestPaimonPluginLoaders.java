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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Closeable;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.paimon.plugin.PluginLoader;
import org.apache.paimon.s3.S3Loader;
import org.junit.jupiter.api.Test;

public class TestPaimonPluginLoaders {

  private static final String S3_LOADER = "org.apache.paimon.s3.S3Loader";
  private static final String S3_FILE_IO = "org.apache.paimon.s3.S3FileIO";

  @Test
  public void testReleaseClosesTheCachedFileSystemsAndForgetsThePluginLoader() throws Exception {
    ClassLoader owner = S3Loader.class.getClassLoader();
    PluginLoader pluginLoader = startPlugin();
    ClassLoader plugin = pluginLoader.submoduleClassLoader();
    AtomicBoolean closed = new AtomicBoolean();
    fileSystemCache(plugin).put("key", (Closeable) () -> closed.set(true));

    ClassLoader released = PaimonPluginLoaders.release(owner, S3_LOADER, S3_FILE_IO);

    assertSame(plugin, released);
    assertTrue(closed.get(), "the cached file system is closed");
    assertTrue(fileSystemCache(plugin).isEmpty(), "and forgotten");
    assertNull(loaderField().get(null), "the next use starts a fresh plugin");
    // not closed: its jar is shared with the plugin loaders of the other catalogs
    assertNotNull(Class.forName("org.apache.hadoop.fs.s3a.S3AFileSystem", false, plugin));
    assertNotSame(pluginLoader, startPlugin());
    PaimonPluginLoaders.release(owner, S3_LOADER, S3_FILE_IO);
  }

  @Test
  public void testAnotherCatalogsPluginLoaderStillReadsTheSharedJar() throws Exception {
    // Every catalog's plugin loader reads the same nested jar (paimon-s3.jar!/paimon-plugin-s3/),
    // through the JVM-wide jar cache: a plugin loader that is closed closes that jar under the
    // others, here a read of the AWS SDK's endpoints that another catalog has just started.
    String endpoints = "com/amazonaws/partitions/endpoints.json";
    ClassLoader released = startPlugin().submoduleClassLoader();
    try (InputStream in = released.getResourceAsStream(endpoints)) {
      assertNotNull(in);
    }
    PluginLoader other = new PluginLoader("paimon-plugin-s3");
    try (InputStream in = other.submoduleClassLoader().getResourceAsStream(endpoints)) {
      assertNotNull(in);
      assertTrue(in.read() >= 0);

      PaimonPluginLoaders.release(S3Loader.class.getClassLoader(), S3_LOADER, S3_FILE_IO);

      assertTrue(in.readAllBytes().length > 0, "the other catalog's read goes on");
    }
  }

  @Test
  public void testReleaseStopsTheAwsSdkProgressThread() throws Exception {
    PluginLoader pluginLoader = startPlugin();
    ClassLoader plugin = pluginLoader.submoduleClassLoader();
    Class<?> holder =
        Class.forName("com.amazonaws.event.SDKProgressPublisher$LazyHolder", true, plugin);
    Field f = holder.getDeclaredField("executor");
    f.setAccessible(true);
    ExecutorService executor = (ExecutorService) f.get(null);
    executor.submit(() -> {}).get(); // the thread that pinned a dropped catalog's class loader

    PaimonPluginLoaders.stopAwsSdkThreads(plugin);

    assertTrue(executor.isShutdown());
    PaimonPluginLoaders.release(S3Loader.class.getClassLoader(), S3_LOADER, S3_FILE_IO);
  }

  @Test
  public void testAPluginLoaderOfAnotherClassLoaderIsLeftAlone() throws Exception {
    PluginLoader pluginLoader = startPlugin();
    try (URLClassLoader other = new URLClassLoader(new URL[0], S3Loader.class.getClassLoader())) {
      // S3Loader resolves to the parent: the plugin is not this class loader's to release
      assertNull(PaimonPluginLoaders.release(other, S3_LOADER, S3_FILE_IO));
    }
    assertSame(pluginLoader, loaderField().get(null));
    PaimonPluginLoaders.release(S3Loader.class.getClassLoader(), S3_LOADER, S3_FILE_IO);
  }

  @Test
  public void testNothingToReleaseWhenThePluginIsMissingOrUnused() throws Exception {
    ClassLoader owner = S3Loader.class.getClassLoader();
    assertNull(PaimonPluginLoaders.release(owner, "org.apache.paimon.nope.NopeLoader", S3_FILE_IO));
    PaimonPluginLoaders.release(owner, S3_LOADER, S3_FILE_IO);
    assertNull(PaimonPluginLoaders.release(owner, S3_LOADER, S3_FILE_IO), "never used");
    assertEquals(
        0, PaimonPluginLoaders.closeFileSystems(owner, "org.apache.paimon.nope.NopeFileIO"));
    assertFalse(PaimonPluginLoaders.release(owner).size() > 0);
  }

  private static PluginLoader startPlugin() throws Exception {
    Method m = S3Loader.class.getDeclaredMethod("getLoader");
    m.setAccessible(true);
    PluginLoader loader = (PluginLoader) m.invoke(null);
    assertNotNull(loader);
    return loader;
  }

  private static Field loaderField() throws Exception {
    Field f = S3Loader.class.getDeclaredField("loader");
    f.setAccessible(true);
    return f;
  }

  @SuppressWarnings("unchecked")
  private static Map<Object, Object> fileSystemCache(ClassLoader plugin) throws Exception {
    Field f = Class.forName(S3_FILE_IO, true, plugin).getDeclaredField("CACHE");
    f.setAccessible(true);
    return (Map<Object, Object>) f.get(null);
  }
}
