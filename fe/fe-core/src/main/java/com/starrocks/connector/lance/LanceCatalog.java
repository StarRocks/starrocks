// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.connector.lance;

import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.exception.StarRocksConnectorException;
import org.apache.hadoop.conf.Configuration;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/** Loads Lance's native runtime with its own Arrow dependencies, exchanging only JSON and strings. */
abstract class LanceCatalog {
    private static class Holder {
        // The SDK's native library binds to this loader, so it belongs to the FE process, not a catalog or request.
        private static final URLClassLoader LOADER = createLoader();
        private static final Class<?> CLIENT = loadClientClass(LOADER);

        private static URLClassLoader createLoader() {
            String home = System.getenv("STARROCKS_HOME");
            if (home == null) {
                throw new IllegalStateException("STARROCKS_HOME is required for Lance metadata");
            }
            try (var files = Files.list(Path.of(home, "lib", "lance-metadata-lib"))) {
                URL[] urls = files.filter(p -> p.toString().endsWith(".jar")).sorted().map(p -> {
                    try {
                        return p.toUri().toURL();
                    } catch (Exception e) {
                        throw new IllegalStateException("Invalid Lance reader library path");
                    }
                }).toArray(URL[]::new);
                return new URLClassLoader(urls, ClassLoader.getPlatformClassLoader());
            } catch (Exception e) {
                throw new IllegalStateException("Install the Lance metadata libraries in FE lib/lance-metadata-lib");
            }
        }
    }

    static Class<?> loadClientClass(URLClassLoader loader) {
        try {
            return loader.loadClass("com.starrocks.lance.metadata.LanceDirectoryNamespace");
        } catch (Exception | LinkageError e) {
            IllegalStateException failure =
                    new IllegalStateException("Install the Lance metadata libraries in FE lib/lance-metadata-lib");
            // A failed initialization cannot publish a usable client; release any JARs already opened.
            try {
                loader.close();
            } catch (IOException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    // A directory listing may reclaim slots by removing confirmed datasets from pending.
    abstract Optional<Map<String, String>> listNamespaces(String location, Supplier<Configuration> hadoopConf,
                                                          int remaining, Set<String> pending);

    abstract String listTables(String location, String options);

    abstract String describeTable(String location, String options, String table);

    abstract String describeTable(String location, String options, String table, String version, String tag);

    abstract String describeBranch(String location, String options, String table, String branch, String version);

    List<LanceIndex> listIndexes(String uri, String options, long version) {
        try (var ignored = Tracers.watchScope(Tracers.Module.EXTERNAL, "Lance.listIndexes")) {
            String result = invoke(false, "listIndexes", uri, options, Long.toString(version));
            return LanceIndex.fromJson(result);
        }
    }

    String invoke(boolean rest, String method, String... args) {
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        try {
            Class<?> client = rest ? Holder.LOADER.loadClass("com.starrocks.lance.metadata.LanceRestNamespace")
                    : Holder.CLIENT;
            Thread.currentThread().setContextClassLoader(client.getClassLoader());
            Class<?>[] types = new Class<?>[args.length];
            Arrays.fill(types, String.class);
            return (String) client.getMethod(method, types).invoke(null, (Object[]) args);
        } catch (InvocationTargetException e) {
            // Third-party failures can include response bodies or signed storage URLs.
            if (rest && e.getCause() instanceof UnsupportedOperationException) {
                throw new StarRocksConnectorException("Lance REST requires ordinary datasets inside the warehouse "
                        + "without managed versioning or vended storage options");
            }
            throw new StarRocksConnectorException("Lance %s %s failed; check catalog access and dataset validity (%s)",
                    rest ? "REST" : "directory", method, e.getCause().getClass().getSimpleName());
        } catch (ReflectiveOperationException | LinkageError e) {
            throw new StarRocksConnectorException(
                    "Cannot initialize the FE Lance metadata reader; check its libraries and JVM options");
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }
}
