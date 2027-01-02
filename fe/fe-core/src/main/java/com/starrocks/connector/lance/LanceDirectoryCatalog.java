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
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

class LanceDirectoryCatalog extends LanceCatalog {
    // With manifests disabled the Lance SDK can only list tables at its root. Discover physical
    // subdirectories read-only, then use the SDK with each selected directory as its own root.
    // An absent result denotes a dataset without a .lance suffix, not an empty namespace.
    @Override
    Optional<Map<String, String>> listNamespaces(String location, Supplier<Configuration> hadoopConf,
                                                 int remaining, Set<String> pending) {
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
                return listRemoteNamespaces(uri, listingUri, fs, remaining, pending);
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
        return listRemoteNamespaces(uri, uri, fs, remaining, Set.of());
    }

    static Optional<Map<String, String>> listRemoteNamespaces(URI catalogUri, URI listingUri, FileSystem fs,
                                                              int remaining, Set<String> pending)
            throws IOException, URISyntaxException {
        Map<String, String> children = new HashMap<>();
        String prefix = catalogUri.getPath().endsWith("/") ? catalogUri.getPath() : catalogUri.getPath() + "/";
        var parent = new org.apache.hadoop.fs.Path(listingUri);
        RemoteIterator<FileStatus> entries = fs.listStatusIterator(parent);
        boolean checkingDatasets = false;
        while (entries.hasNext()) {
            FileStatus entry = entries.next();
            String name = entry.getPath().getName();
            // Identify a dataset from the listing itself. Probing every sibling for _versions
            // would add a HEAD and a LIST per directory even for a single table lookup.
            if (entry.isDirectory() && name.equals("_versions")) {
                return Optional.empty();
            }
            if (entry.isDirectory() && !entry.isSymlink() && isNamespace(name)) {
                // Only probe for suffixless datasets when the listing would exceed the budget.
                // The parent's own _versions entry may also occur later in the listing.
                if ((checkingDatasets || children.size() == remaining)
                        && fs.exists(new org.apache.hadoop.fs.Path(entry.getPath(), "_versions"))) {
                    continue;
                }
                if (!checkingDatasets && children.size() == remaining) {
                    if (fs.exists(new org.apache.hadoop.fs.Path(parent, "_versions"))) {
                        return Optional.empty();
                    }
                    // Both earlier siblings and this listing can contain unvisited datasets.
                    remaining += removeDatasets(pending, listingUri, fs);
                    removeDatasets(children.values(), listingUri, fs);
                    checkingDatasets = true;
                }
                // Preserve the catalog scheme and authority even if Hadoop qualifies s3 as s3a or wasbs as abfss.
                URI child = new URI(catalogUri.getScheme(), catalogUri.getAuthority(), prefix + name, null, null);
                addNamespace(children, name, child.toASCIIString(), remaining);
            }
        }
        return Optional.of(children);
    }

    private static int removeDatasets(Collection<String> locations, URI listingUri, FileSystem fs)
            throws IOException, URISyntaxException {
        int before = locations.size();
        var iterator = locations.iterator();
        while (iterator.hasNext()) {
            URI location = URI.create(iterator.next());
            // Use the listing authority for WASB catalogs listed through ABFS.
            URI directory = new URI(listingUri.getScheme(), listingUri.getAuthority(), location.getPath(), null, null);
            var path = new org.apache.hadoop.fs.Path(directory);
            if (!directory.equals(listingUri) && fs.exists(new org.apache.hadoop.fs.Path(path, "_versions"))) {
                iterator.remove();
            }
        }
        return before - locations.size();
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
