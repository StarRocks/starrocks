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
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.RemoteIterator;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/** Loads Lance's native runtime with its own Arrow dependencies, exchanging only JSON and strings. */
class LanceDirectoryCatalog {
    private static class Holder {
        // The SDK's native library binds to this loader, so it belongs to the FE process, not a catalog or request.
        private static final URLClassLoader LOADER = createLoader();
        private static final Class<?> CLIENT = loadClientClass(LOADER);

        private static URLClassLoader createLoader() {
            String home = System.getenv("STARROCKS_HOME");
            if (home == null) {
                throw new IllegalStateException("STARROCKS_HOME is required for Lance directory metadata");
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

    // With manifests disabled the Lance SDK can only list tables at its root. Discover physical
    // subdirectories read-only, then use the SDK with each selected directory as its own root.
    // An absent result denotes a dataset without a .lance suffix, not an empty namespace.
    Optional<Map<String, String>> listNamespaces(String location, Supplier<Configuration> hadoopConf, int remaining) {
        try (var ignored = Tracers.watchScope(Tracers.Module.EXTERNAL, "Lance.listNamespaces")) {
            URI uri = URI.create(location);
            if (uri.getScheme() == null || "file".equalsIgnoreCase(uri.getScheme())) {
                Path parent = uri.getScheme() == null ? Path.of(location) : Path.of(uri);
                return listLocalNamespaces(parent, remaining);
            }
            Configuration conf = hadoopConf.get();
            FileSystem fs = FileSystem.get(uri, conf);
            // A client created with caching disabled belongs to this listing.
            try (FileSystem owned = conf.getBoolean("fs." + uri.getScheme() + ".impl.disable.cache", false) ? fs : null) {
                return listRemoteNamespaces(uri, fs, remaining);
            }
        } catch (StarRocksConnectorException e) {
            throw e;
        } catch (Exception e) {
            // Storage exceptions can contain signed URLs or credentials.
            throw new StarRocksConnectorException("Failed to list Lance namespaces; check warehouse access (%s)",
                    e.getClass().getSimpleName());
        }
    }

    private static Optional<Map<String, String>> listLocalNamespaces(Path parent, int remaining) throws IOException {
        Map<String, String> children = new HashMap<>();
        if (Files.exists(parent.resolve("_versions"), LinkOption.NOFOLLOW_LINKS)) {
            return Optional.empty();
        }
        try (var entries = Files.newDirectoryStream(parent)) {
            for (Path path : entries) {
                String name = path.getFileName().toString();
                if (isNamespace(name) && Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
                    addNamespace(children, name, path.toUri().toASCIIString(), remaining);
                }
            }
        }
        return Optional.of(children);
    }

    static Optional<Map<String, String>> listRemoteNamespaces(URI uri, FileSystem fs, int remaining)
            throws IOException, URISyntaxException {
        Map<String, String> children = new HashMap<>();
        String prefix = uri.getPath().endsWith("/") ? uri.getPath() : uri.getPath() + "/";
        RemoteIterator<FileStatus> entries = fs.listStatusIterator(new org.apache.hadoop.fs.Path(uri));
        while (entries.hasNext()) {
            FileStatus entry = entries.next();
            String name = entry.getPath().getName();
            // Identify a dataset from the listing itself. Probing every sibling for _versions
            // would add a HEAD and a LIST per directory even for a single table lookup.
            if (entry.isDirectory() && name.equals("_versions")) {
                return Optional.empty();
            }
            if (entry.isDirectory() && !entry.isSymlink() && isNamespace(name)) {
                // Preserve the catalog scheme and authority even if Hadoop qualifies s3 as s3a.
                URI child = new URI(uri.getScheme(), uri.getAuthority(), prefix + name, null, null);
                addNamespace(children, name, child.toASCIIString(), remaining);
            }
        }
        return Optional.of(children);
    }

    private static boolean isNamespace(String name) {
        return !name.isEmpty() && !name.equals(".") && !name.equals("..") && !name.equals("_versions")
                && !name.equals("__manifest") && !name.endsWith(".lance")
                && name.chars().noneMatch(c -> c == '/' || c == '\\' || Character.isISOControl(c));
    }

    private static void addNamespace(Map<String, String> children, String name, String location, int remaining) {
        children.put(name, location);
        if (children.size() > remaining) {
            throw new StarRocksConnectorException("Lance namespace count exceeds lance.namespace.max_count");
        }
    }

    String listTables(String warehouse, String options) {
        return invoke("listTables", warehouse, options);
    }

    String describeTable(String warehouse, String options, String table) {
        return invoke("describeTable", warehouse, options, table);
    }

    private String invoke(String method, String... args) {
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        try {
            Class<?> client = Holder.CLIENT;
            Thread.currentThread().setContextClassLoader(client.getClassLoader());
            Class<?>[] types = new Class<?>[args.length];
            Arrays.fill(types, String.class);
            return (String) client.getMethod(method, types).invoke(null, (Object[]) args);
        } catch (InvocationTargetException e) {
            // Third-party failures can include response bodies or signed storage URLs.
            throw new StarRocksConnectorException("Lance directory " + method
                    + " failed; check storage access and dataset validity ("
                    + e.getCause().getClass().getSimpleName() + ")");
        } catch (ReflectiveOperationException | LinkageError e) {
            throw new StarRocksConnectorException(
                    "Cannot initialize the FE Lance metadata reader; check its libraries and JVM options");
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }
}
