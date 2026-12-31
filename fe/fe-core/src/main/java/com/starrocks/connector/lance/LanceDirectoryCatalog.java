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
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

class LanceDirectoryCatalog extends LanceCatalog {
    // With manifests disabled the Lance SDK can only list tables at its root. Discover physical
    // subdirectories read-only, then use the SDK with each selected directory as its own root.
    // An absent result denotes a dataset without a .lance suffix, not an empty namespace.
    @Override
    Optional<Map<String, String>> listNamespaces(String location, Supplier<Configuration> hadoopConf, int remaining) {
        try (var ignored = Tracers.watchScope(Tracers.Module.EXTERNAL, "Lance.listNamespaces")) {
            URI uri = URI.create(location);
            if (uri.getScheme() == null || "file".equalsIgnoreCase(uri.getScheme())) {
                Path parent = uri.getScheme() == null ? Path.of(location) : Path.of(uri);
                return listLocalNamespaces(parent, remaining);
            }
            Configuration conf = hadoopConf.get();
            URI listingUri = LanceStorageOptions.toHadoopListingUri(uri, conf);
            FileSystem fs = FileSystem.get(listingUri, conf);
            // A client created with caching disabled belongs to this listing.
            try (FileSystem owned = conf.getBoolean("fs." + listingUri.getScheme() + ".impl.disable.cache", false)
                    ? fs : null) {
                return listRemoteNamespaces(uri, listingUri, fs, remaining);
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
                if (isNamespace(name) && Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
                        && !Files.exists(path.resolve("_versions"), LinkOption.NOFOLLOW_LINKS)) {
                    addNamespace(children, name, path.toUri().toASCIIString(), remaining);
                }
            }
        }
        return Optional.of(children);
    }

    static Optional<Map<String, String>> listRemoteNamespaces(URI uri, FileSystem fs, int remaining)
            throws IOException, URISyntaxException {
        return listRemoteNamespaces(uri, uri, fs, remaining);
    }

    static Optional<Map<String, String>> listRemoteNamespaces(URI catalogUri, URI listingUri, FileSystem fs,
                                                              int remaining)
            throws IOException, URISyntaxException {
        Map<String, String> children = new HashMap<>();
        String prefix = catalogUri.getPath().endsWith("/") ? catalogUri.getPath() : catalogUri.getPath() + "/";
        RemoteIterator<FileStatus> entries = fs.listStatusIterator(new org.apache.hadoop.fs.Path(listingUri));
        while (entries.hasNext()) {
            FileStatus entry = entries.next();
            String name = entry.getPath().getName();
            // Identify a dataset from the listing itself. Probing every sibling for _versions
            // would add a HEAD and a LIST per directory even for a single table lookup.
            if (entry.isDirectory() && name.equals("_versions")) {
                return Optional.empty();
            }
            if (entry.isDirectory() && !entry.isSymlink() && isNamespace(name)) {
                // Preserve the catalog scheme and authority even if Hadoop qualifies s3 as s3a or wasbs as abfss.
                URI child = new URI(catalogUri.getScheme(), catalogUri.getAuthority(), prefix + name, null, null);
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

    @Override
    String listTables(String warehouse, String options) {
        return invoke(false, "listTables", warehouse, options);
    }

    @Override
    String describeTable(String warehouse, String options, String table) {
        return invoke(false, "describeTable", warehouse, options, table);
    }

    @Override
    String describeTable(String warehouse, String options, String table, String version, String tag) {
        return invoke(false, "describeTable", warehouse, options, table, version, tag);
    }

    @Override
    String describeBranch(String warehouse, String options, String table, String branch, String version) {
        return invoke(false, "describeBranch", warehouse, options, table, branch, version);
    }
}
