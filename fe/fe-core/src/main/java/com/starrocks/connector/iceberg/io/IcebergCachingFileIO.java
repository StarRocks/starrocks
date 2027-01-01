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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/iceberg/pull/4518

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.connector.iceberg.io;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Weigher;
import com.google.common.base.Strings;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.concurrent.lock.BlockingCallValidator;
import com.starrocks.common.util.concurrent.lock.LockInvariantViolationException;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hadoop.HadoopExt;
import com.starrocks.connector.share.iceberg.AzurePathNormalizingFileIO;
import com.starrocks.connector.share.iceberg.SerializableTable;
import com.starrocks.credential.gcp.GCPCloudConfigurationProvider;
import com.starrocks.fs.azure.AzBlobURI;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.hadoop.HadoopConfigurable;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.hadoop.HadoopOutputFile;
import org.apache.iceberg.hadoop.Util;
import org.apache.iceberg.io.ByteBufferInputStream;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.util.SerializableSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.regex.Pattern;

import static com.starrocks.credential.azure.AzureCloudConfigurationProvider.ADLS_ENDPOINT;
import static com.starrocks.credential.azure.AzureCloudConfigurationProvider.ADLS_SAS_TOKEN;
import static com.starrocks.credential.azure.AzureCloudConfigurationProvider.BLOB_ENDPOINT;

/**
 * Implementation of FileIO that adds metadata content caching features.
 */
public class IcebergCachingFileIO implements FileIO, HadoopConfigurable {
    private static final Logger LOG = LogManager.getLogger(IcebergCachingFileIO.class);
    private static final int BUFFER_CHUNK_SIZE = 4 * 1024 * 1024; // 4MB
    private static final long CACHE_MAX_ENTRY_SIZE = Config.iceberg_metadata_cache_max_entry_size;
    private static final long MEMORY_CACHE_CAPACITY = Config.iceberg_metadata_memory_cache_capacity;
    private static final long MEMORY_CACHE_EXPIRATION_SECONDS = Config.iceberg_metadata_memory_cache_expiration_seconds;
    private static final boolean ENABLE_DISK_CACHE = Config.enable_iceberg_metadata_disk_cache;
    @Deprecated
    public static final String FILEIO_CACHE_MAX_TOTAL_BYTES = "fileIO.cache.max-total-bytes";
    public static final String METADATA_CACHE_DISK_PATH = Config.iceberg_metadata_cache_disk_path;
    public static final long DISK_CACHE_CAPACITY = Config.iceberg_metadata_disk_cache_capacity;
    public static final long DISK_CACHE_EXPIRATION_SECONDS = Config.iceberg_metadata_disk_cache_expiration_seconds;

    private transient ContentCache fileContentCache;
    private ResolvingFileIO wrappedIO;
    private Map<String, String> properties;
    private SerializableSupplier<Configuration> conf;
    private static final Pattern HADOOP_CATALOG_METADATA_JSON_PATTERN =
            Pattern.compile("^v\\d+(\\.gz)?\\.metadata\\.json(\\.gz)?$");

    @Override
    public void initialize(Map<String, String> properties) {
        this.properties = properties;
        String userFileIOImpl = properties.get(CatalogProperties.FILE_IO_IMPL);
        if (userFileIOImpl != null && !userFileIOImpl.equals(IcebergCachingFileIO.class.getName())) {
            // User specified a custom io-impl, create and wrap it
            try {
                this.wrappedIO = (FileIO) Class.forName(userFileIOImpl).getDeclaredConstructor().newInstance();
            } catch (Exception e) {
                throw new StarRocksConnectorException("Failed to create FileIO instance: " + userFileIOImpl, e);
            }
        } else {
            wrappedIO = new ResolvingFileIO();
        }
        wrappedIO.initialize(properties);

        if (conf != null) {
            setWrappedConf(conf.get());
        }

        if (ENABLE_DISK_CACHE) {
            this.fileContentCache = TwoLevelCacheHolder.INSTANCE;
        } else {
            this.fileContentCache = MemoryCacheHolder.INSTANCE;
        }
    }

    @Override
    public void close() {
        try {
            if (wrappedIO instanceof Closeable) {
                ((Closeable) wrappedIO).close();
            }
            if (fileContentCache instanceof Closeable) {
                ((Closeable) fileContentCache).close();
            }
        } catch (IOException e) {
            LOG.error("Error closing resources", e);
        }
    }

    @Override
    public Configuration getConf() {
        return conf.get();
    }

    @Override
    public void setConf(Configuration conf) {
        this.conf = new SharedConfiguration(conf);
        if (wrappedIO != null) {
            setWrappedConf(conf);
        }
    }

    // ResolvingFileIO.setConf copies the configuration into a SerializableConfiguration, which rebuilds a
    // second Configuration on first use. A table whose REST load response carries its own config or
    // credentials gets its own FileIO, so those copies (~80-180 KB with a default Hadoop configuration) were
    // retained per cached table. Hand the wrapped IO a reference instead. serializeConfWith replaces its
    // supplier in one assignment (its getConf() is null-safe, and the argument is ignored), so a concurrent
    // newInputFile never sees a half-set configuration.
    private void setWrappedConf(Configuration conf) {
        wrappedIO.serializeConfWith(ignored -> new SharedConfiguration(conf));
    }

    // Shares the Configuration in memory and copies it only when serialized (a table shipped in a split).
    // The copy is a SerializableTable.SerializableConfSupplier, not a lambda or a class of fe-core: a
    // concurrent newInputFile can put this supplier back on the wrapped IO after SerializableTable installed
    // its own, and the BE deserializing the split has neither fe-core nor this class.
    private static final class SharedConfiguration implements SerializableSupplier<Configuration> {
        private final transient Configuration conf;

        private SharedConfiguration(Configuration conf) {
            this.conf = conf;
        }

        @Override
        public Configuration get() {
            return conf;
        }

        private Object writeReplace() {
            return new SerializableTable.SerializableConfSupplier(conf);
        }
    }

    @Override
    public void serializeConfWith(Function<Configuration, SerializableSupplier<Configuration>> confSerializer) {
        if (wrappedIO instanceof HadoopConfigurable) {
            ((HadoopConfigurable) wrappedIO).serializeConfWith(confSerializer);
        }
    }

    @Override
    public InputFile newInputFile(String path) {
        return newInputFile(path, -1);
    }

    // Iceberg opens manifests (and data/delete files) through this overload with the length it already
    // knows from the manifest list. Keep it, so neither the cache decision nor the cache fill has to stat
    // the object first.
    @Override
    public InputFile newInputFile(String path, long length) {
        try {
            String normalizedPath = AzurePathNormalizingFileIO.normalizeAzurePath(path);
            setWrappedConf(buildConfFromProperties(properties, normalizedPath));
            InputFile wrappedInputFile = length >= 0 ? wrappedIO.newInputFile(normalizedPath, length)
                    : wrappedIO.newInputFile(normalizedPath);
            // Keep the caller's path as location(): the content cache and the parsed-manifest caches
            // (seeded under ManifestFile.path()) are keyed by it. Only the storage access is normalized.
            return new CachingInputFile(fileContentCache, wrappedInputFile, path, length);
        } catch (StarRocksException e) {
            String errorMessage = String.format("Failed to new input file for path: %s, properties: %s", path, properties);
            LOG.error(errorMessage, e);
            throw new StarRocksConnectorException(errorMessage, e);
        }
    }

    @Override
    public OutputFile newOutputFile(String path) {
        try {
            String normalizedPath = AzurePathNormalizingFileIO.normalizeAzurePath(path);
            setWrappedConf(buildConfFromProperties(properties, normalizedPath));
            // Wrapped rather than returned as is: newOutputFile itself contacts nothing -- the wait is in
            // create()/createOrOverwrite() on the object handed back, which is where the guard has to be.
            // Returned as the wrapped IO made it, deliberately. The write has no door and cannot have one
            // here: the wait is in create() on this object, but iceberg dispatches on what the object *is*
            // -- Parquet.WriteBuilder and ParquetIO look for HadoopOutputFile and for NativelyEncryptedFile
            // -- so wrapping it to add a guard would quietly move the writer onto its generic path and take
            // the Hadoop configuration, the block size and native encryption with it. An observability
            // change does not get to cost that; the gap is recorded in BlockingCallValidator's javadoc.
            return wrappedIO.newOutputFile(normalizedPath);
        } catch (StarRocksException e) {
            String errorMessage = String.format("Failed to new output file for path: %s, properties: %s", path, properties);
            LOG.error(errorMessage, e);
            throw new StarRocksConnectorException(errorMessage, e);
        }
    }

    @Override
    public void deleteFile(String path) {
        // No cache in front of a delete: it always goes out. Reached by table purge and by the cleanup of
        // a failed commit, both of which can run inside a DDL's database lock.
        BlockingCallValidator.validateNotUnderLock("remote-storage");
        wrappedIO.deleteFile(AzurePathNormalizingFileIO.normalizeAzurePath(path));
        // remove from cache, keyed by the caller's path like CachingInputFile.location().
        fileContentCache.invalidate(path);
    }

    public FileIO getWrappedIO() {
        return wrappedIO;
    }

    @Override
    public Map<String, String> properties() {
        return wrappedIO.properties();
    }

    public Configuration buildConfFromProperties(Map<String, String> properties, String path) throws StarRocksException {
        // build Hadoop configuration from properties for HadoopFileIO
        PathConf pathConf = new PathConf(conf.get());
        applyVendedCredentials(pathConf, properties, path);
        keyFileSystemCacheOnCredentials(pathConf, path);
        return pathConf.result();
    }

    // The configuration of one path: the base until something is written, then a copy of the base. Every write
    // goes through write(), so a path that needs no change (s3, oss, hdfs, ... without a vended Azure/GCS token)
    // gets the base itself, the one setConf already gave the wrapped IO, and a change can never reach the base.
    // Every manifest open comes through here, and copying a Configuration synchronizes on the source, so copying
    // unconditionally queued the planning threads of every query on the catalog on that one monitor.
    private static final class PathConf {
        private final Configuration base;
        private Configuration copy;

        private PathConf(Configuration base) {
            this.base = base;
        }

        private Configuration read() {
            return copy != null ? copy : base;
        }

        private Configuration write() {
            if (copy == null) {
                copy = new Configuration(base);
            }
            return copy;
        }

        private Configuration result() {
            return read();
        }
    }

    private static boolean isCredentialKeyedScheme(Configuration conf, String path) {
        String scheme = new Path(path).toUri().getScheme();
        if (scheme == null) {
            // FileSystem.get() resolves a scheme-less path through fs.defaultFS.
            scheme = FileSystem.getDefaultUri(conf).getScheme();
        }
        return scheme != null && CREDENTIAL_KEYED_SCHEMES.contains(scheme);
    }

    private static void applyVendedCredentials(PathConf pathConf, Map<String, String> properties, String path)
            throws StarRocksException {
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (entry.getKey().startsWith(ADLS_SAS_TOKEN) && entry.getKey().endsWith(ADLS_ENDPOINT)) {
                // Handle Azure ADLS SAS token
                String endpoint = entry.getKey().substring(ADLS_SAS_TOKEN.length());
                pathConf.write().set(String.format("fs.azure.account.auth.type.%s", endpoint),
                        "SAS");
                pathConf.write().set(String.format("fs.azure.sas.fixed.token.%s", endpoint),
                        entry.getValue());
                return;
            } else if (entry.getKey().startsWith(ADLS_SAS_TOKEN) && (entry.getKey().endsWith(BLOB_ENDPOINT))) {
                // Handle Azure Blob SAS token
                AzBlobURI uri = AzBlobURI.parse(path);
                String key =
                        String.format("fs.azure.sas.%s.%s.blob.core.windows.net", uri.getContainer(), uri.getAccount());
                pathConf.write().set(key, entry.getValue());
                return;
            } else if (entry.getKey().equals(GCPCloudConfigurationProvider.GCS_ACCESS_TOKEN)) {
                // Handle GCS access token
                pathConf.write().set(GCPCloudConfigurationProvider.AUTH_TYPE_KEY,
                        GCPCloudConfigurationProvider.AUTH_TYPE_ACCESS_TOKEN_PROVIDER);
                pathConf.write().set(GCPCloudConfigurationProvider.ACCESS_TOKEN_PROVIDER_KEY,
                        GCPCloudConfigurationProvider.ACCESS_TOKEN_PROVIDER_IMPL);
                pathConf.write().set(GCPCloudConfigurationProvider.LEGACY_ACCESS_TOKEN_PROVIDER_IMPL_KEY,
                        GCPCloudConfigurationProvider.ACCESS_TOKEN_PROVIDER_IMPL);
                // The base conf may carry catalog-level impersonation, which gcs-connector would apply
                // on top of the vended token; vended tokens typically lack IAM impersonation permission.
                pathConf.write().unset(GCPCloudConfigurationProvider.IMPERSONATION_SERVICE_ACCOUNT_KEY);
                pathConf.write().set(GCPCloudConfigurationProvider.ACCESS_TOKEN_KEY, entry.getValue());
                pathConf.write().set(GCPCloudConfigurationProvider.TOKEN_EXPIRATION_KEY,
                        properties.getOrDefault(GCPCloudConfigurationProvider.GCS_ACCESS_TOKEN_EXPIRES_AT,
                                String.valueOf(Long.MAX_VALUE)));
                return;
            }
        }
    }

    // GCSFileIO/ADLSFileIO are absent from the FE classpath, so ResolvingFileIO falls back to HadoopFileIO and
    // Hadoop's FileSystem cache. The FileSystem reads its credential once, at initialize(), so the cache key
    // has to separate credentials. The catalog's CloudConfiguration string is already in the key, but it
    // records config resources by file name only and knows nothing of vended tokens, so the final auth
    // settings of these schemes are fingerprinted into HadoopExt.HADOOP_DYNAMIC_CREDENTIAL_PREFIX entries,
    // which hadoop-ext adds to the key and evicts once idle.
    //
    // Applied to the schemes below only, so hdfs/oss/cosn keep today's cache behavior. Within them the
    // entries do not depend on the path: ResolvingFileIO hands this Configuration to the HadoopFileIO it
    // creates for the first path of an impl and keeps it for every later path of that impl, and one ADLS
    // impl serves abfs, abfss, wasb and wasbs.
    private static final Set<String> CREDENTIAL_KEYED_SCHEMES = Set.of("gs", "abfs", "abfss", "wasb", "wasbs", "adl");
    // hadoop.security.credential.* covers secrets kept in a credential provider (e.g. JCEKS), which the
    // connectors read through Configuration.getPassword().
    private static final Map<String, List<String>> CREDENTIAL_FINGERPRINT_PREFIXES = Map.of(
            "gs", List.of("fs.gs.", "google.cloud.", "hadoop.security.credential."),
            "azure", List.of("fs.azure.", "fs.adl.", "dfs.adls.", "hadoop.security.credential."));

    private static void keyFileSystemCacheOnCredentials(PathConf pathConf, String path) {
        if (!isCredentialKeyedScheme(pathConf.read(), path)) {
            return;
        }
        for (Map.Entry<String, List<String>> family : CREDENTIAL_FINGERPRINT_PREFIXES.entrySet()) {
            Configuration conf = pathConf.read();
            Map<String, String> entries = new TreeMap<>();
            for (Map.Entry<String, String> entry : conf) {
                for (String prefix : family.getValue()) {
                    if (entry.getKey().startsWith(prefix)) {
                        entries.put(entry.getKey(), conf.get(entry.getKey()));
                        break;
                    }
                }
            }
            Hasher hasher = Hashing.sha256().newHasher();
            for (Map.Entry<String, String> entry : entries.entrySet()) {
                hasher.putString(entry.getKey(), StandardCharsets.UTF_8).putByte((byte) 0);
                hasher.putString(Strings.nullToEmpty(entry.getValue()), StandardCharsets.UTF_8).putByte((byte) 0);
            }
            pathConf.write().set(HadoopExt.HADOOP_DYNAMIC_CREDENTIAL_PREFIX + family.getKey(), hasher.hash().toString());
        }
    }

    private static class CacheEntry {
        private final long length;
        private final List<ByteBuffer> buffers;

        private CacheEntry(long length, List<ByteBuffer> buffers) {
            this.length = length;
            this.buffers = buffers;
        }
    }

    private static class DiskCacheEntry {
        private final long length;
        private final InputFile inputFile;
        private final AtomicInteger useCount = new AtomicInteger(0);

        private DiskCacheEntry(long length, InputFile inputFile) {
            this.length = length;
            this.inputFile = inputFile;
        }

        public SeekableInputStream toSeekableInputStream() {
            return this.inputFile.newStream();
        }

        public boolean isExistOnDisk() {
            if (this.inputFile == null) {
                return false;
            } else {
                HadoopInputFile hadoopInputFile = (HadoopInputFile) this.inputFile;
                try {
                    return hadoopInputFile.getFileSystem().exists(hadoopInputFile.getPath());
                } catch (IOException e) {
                    return false;
                }
            }
        }

        public int pin() {
            return useCount.incrementAndGet();
        }

        public int unpin() {
            return useCount.decrementAndGet();
        }

        public static DiskCacheEntry newDiskCacheEntry(SeekableInputStream stream, long fileLength, String key) {
            long totalBytesToRead = fileLength;
            HadoopOutputFile tmpOutputFile = (HadoopOutputFile) IOUtil.getTmpOutputFile(
                    METADATA_CACHE_DISK_PATH, key);
            PositionOutputStream outputStream = tmpOutputFile.createOrOverwrite();
            try {
                Path localFilePath = new Path(IOUtil.remoteToLocalFilePath(METADATA_CACHE_DISK_PATH, key));
                while (totalBytesToRead > 0) {
                    // read the stream in 4MB chunk
                    int bytesToRead = (int) Math.min(BUFFER_CHUNK_SIZE, totalBytesToRead);
                    byte[] buf = new byte[bytesToRead];
                    int bytesRead = IOUtil.readRemaining(stream, buf, 0, bytesToRead);
                    totalBytesToRead -= bytesRead;

                    if (bytesRead < bytesToRead) {
                        // Read less than it should be, possibly hitting EOF.
                        // Set smaller ByteBuffer limit and break out of the loop.
                        outputStream.write(buf, 0, bytesRead);
                        break;
                    } else {
                        outputStream.write(buf);
                    }
                }
                stream.close();
                outputStream.close();
                if (!tmpOutputFile.getFileSystem().rename(tmpOutputFile.getPath(), localFilePath)) {
                    LOG.warn("failed on rename: {} to {}", tmpOutputFile.getPath().toString(),
                            localFilePath.toString());
                    tmpOutputFile.getFileSystem().delete(tmpOutputFile.getPath(), false);
                    // for mapping function :If the specified key is not already associated with a value,
                    // attempts to compute its value using the given mapping function
                    // and enters it into this cache unless null.
                    return null;
                } else {
                    return new DiskCacheEntry(fileLength - totalBytesToRead,
                            IOUtil.getInputFile(localFilePath));
                }
            } catch (IOException ex) {
                try {
                    IOUtil.closeInputStreamIgnoreException(stream);
                    IOUtil.closeOutputStreamIgnoreException(outputStream);
                    tmpOutputFile.getFileSystem().delete(tmpOutputFile.getPath(), false);
                } catch (IOException ioException) {
                    LOG.warn("failed on deleting file : {}. msg: {}", tmpOutputFile.getPath(), ioException);
                }
                throw new UncheckedIOException(ex);
            } catch (IllegalArgumentException e) {
                IOUtil.closeInputStreamIgnoreException(stream);
                IOUtil.closeOutputStreamIgnoreException(outputStream);
                throw e;
            }
        }
    }

    public abstract static class ContentCache {
        private final long maxContentLength;

        private ContentCache() {
            this.maxContentLength = CACHE_MAX_ENTRY_SIZE;
        }

        public long maxContentLength() {
            return maxContentLength;
        }

        public abstract CacheEntry get(String key, Function<String, CacheEntry> mappingFunction);

        public abstract void invalidate(String key);

        public abstract long getLength(String key);

        public abstract boolean exists(String key);

        public boolean isExistOnDiskCache(String key) {
            return false;
        }

        public SeekableInputStream getDiskSeekableStream(String key) {
            return null;
        }

        public DiskCacheEntry getDiskCacheEntry(String key, Function<String, DiskCacheEntry> mappingFunction) {
            return null;
        }
    }

    private static class MemoryCacheHolder {
        static final ContentCache INSTANCE = new MemoryContentCache();
    }

    public static class MemoryContentCache extends ContentCache {
        private final Cache<String, CacheEntry> cache;

        private MemoryContentCache() {
            super();

            Caffeine<Object, Object> builder = Caffeine.newBuilder();
            this.cache = builder.maximumWeight(MEMORY_CACHE_CAPACITY)
                    .expireAfterAccess(MEMORY_CACHE_EXPIRATION_SECONDS, TimeUnit.SECONDS)
                    .weigher((Weigher<String, CacheEntry>) (key, value) -> (int) Math.min(value.length, Integer.MAX_VALUE))
                    .recordStats()
                    .removalListener(((key, value, cause) -> {
                        LOG.debug(key + " to be eliminated, reason: " + cause);
                    })).build();
        }

        @Override
        public CacheEntry get(String key, Function<String, CacheEntry> mappingFunction) {
            return cache.get(key, mappingFunction);
        }

        @Override
        public void invalidate(String key) {
            cache.invalidate(key);
        }

        @Override
        public long getLength(String key) {
            CacheEntry buf = cache.getIfPresent(key);
            if (buf != null) {
                return buf.length;
            } else {
                return -1;
            }
        }

        @Override
        public boolean exists(String key) {
            CacheEntry buf = cache.getIfPresent(key);
            return buf != null;
        }
    }

    private static class TwoLevelCacheHolder {
        static final ContentCache INSTANCE = new TwoLevelContentCache();
    }

    public static class TwoLevelContentCache extends ContentCache {
        private final Cache<String, CacheEntry> memCache;
        private final Cache<String, DiskCacheEntry> diskCache;

        private TwoLevelContentCache() {
            super();

            Caffeine<Object, Object> diskCacheBuilder = Caffeine.newBuilder();
            this.diskCache = diskCacheBuilder.maximumWeight(DISK_CACHE_CAPACITY)
                    .expireAfterAccess(DISK_CACHE_EXPIRATION_SECONDS, TimeUnit.SECONDS)
                    .weigher((Weigher<String, DiskCacheEntry>) (key, value) ->
                            (int) Math.min(value.length, Integer.MAX_VALUE))
                    .recordStats()
                    // use sync evictionListener to avoid delete file newly generated by another thread
                    .evictionListener((key, value, cause) -> {
                        if (value.useCount.get() > 0) {
                            // Entry evicted by Caffeine while still in use. Skip delete—file remains as a temporary orphan.
                            // It will be reloaded and properly evicted on next FE restart.
                            LOG.warn("diskCache eviction skipped for pinned entry: key={}, useCount={}, " +
                                            "size={}MB, cause={}", key, value.useCount.get(),
                                    value.length >> 20, cause);
                            return;
                        }
                        LOG.debug("diskCache eviction: key={}, size={}MB, cause={}",
                                key, value.length >> 20, cause);
                        IOUtil.deleteLocalFileWithRemotePath(key);
                    }).build();

            Caffeine<Object, Object> builder = Caffeine.newBuilder();
            this.memCache = builder.maximumWeight(MEMORY_CACHE_CAPACITY)
                    .expireAfterAccess(MEMORY_CACHE_EXPIRATION_SECONDS, TimeUnit.SECONDS)
                    .weigher((Weigher<String, CacheEntry>) (key, value) -> (int) Math.min(value.length, Integer.MAX_VALUE))
                    .recordStats()
                    .removalListener(((key, value, cause) -> {
                        LOG.debug(key + " to be eliminated to disk, reason: " + cause);
                        if (isExistOnDiskCache(key)) {
                            LOG.debug(key + " has cached on disk");
                            return;
                        }
                        this.getDiskCacheEntry(key, k -> DiskCacheEntry.newDiskCacheEntry(
                                ByteBufferInputStream.wrap(value.buffers), value.length, key));
                    })).build();

            loadMetadataDiskCache();
        }

        private void loadMetadataDiskCache() {
            ExecutorService executor = Executors.newSingleThreadExecutor();
            FileSystem fs = Util.getFs(IOUtil.getLocalDiskDirPath(METADATA_CACHE_DISK_PATH), new Configuration());
            executor.submit(() -> {
                try {
                    RemoteIterator<LocatedFileStatus>
                            it = fs.listFiles(IOUtil.getLocalDiskDirPath(METADATA_CACHE_DISK_PATH), true);
                    while (it.hasNext()) {
                        LocatedFileStatus locatedFileStatus = it.next();
                        if (locatedFileStatus.isDirectory()) {
                            continue;
                        }
                        Path localPath = locatedFileStatus.getPath();
                        InputFile localInputFile = IOUtil.getInputFile(localPath);
                        String key = IOUtil.localFileToRemote(localPath, METADATA_CACHE_DISK_PATH);
                        diskCache.put(key, new DiskCacheEntry(locatedFileStatus.getLen(), localInputFile));
                        LOG.debug("load metadata to disk cache: {} from {}", key, localPath.toString());
                    }
                } catch (Exception e) {
                    // Ignore, exception would not have affection on Diskcache
                    LOG.warn("Encountered exception when loading disk metadata ", e);
                }
            });
            executor.shutdown();
        }

        @Override
        public CacheEntry get(String key, Function<String, CacheEntry> mappingFunction) {
            return memCache.get(key, mappingFunction);
        }

        @Override
        public long getLength(String key) {
            CacheEntry buf = memCache.getIfPresent(key);
            if (buf != null) {
                return buf.length;
            } else {
                DiskCacheEntry entry = diskCache.getIfPresent(key);
                if (entry != null) {
                    return entry.length;
                }
                return -1;
            }
        }

        @Override
        public boolean exists(String key) {
            CacheEntry buf = memCache.getIfPresent(key);
            return buf != null || isExistOnDiskCache(key);
        }

        @Override
        public void invalidate(String key) {
            memCache.invalidate(key);
            diskCache.asMap().computeIfPresent(key, (k, v) -> {
                IOUtil.deleteLocalFileWithRemotePath(k);
                return null;
            });
        }

        @Override
        public boolean isExistOnDiskCache(String key) {
            DiskCacheEntry entry = diskCache.getIfPresent(key);
            if (entry != null && !entry.isExistOnDisk()) {
                diskCache.asMap().computeIfPresent(key, (k, v) -> {
                    IOUtil.deleteLocalFileWithRemotePath(k);
                    return null;
                });
                return false;
            }
            return entry != null;
        }

        @Override
        public SeekableInputStream getDiskSeekableStream(String key) {
            DiskCacheEntry diskCacheEntry = diskCache.asMap().computeIfPresent(key, (k, v) -> {
                v.pin();
                LOG.debug("diskCache pin: key={}, useCount={}, size={}MB, stats=[{}]",
                        k, v.useCount.get(), v.length >> 20, diskCache.stats());
                return v;
            });
            if (diskCacheEntry != null) {
                try {
                    SeekableInputStream stream = diskCacheEntry.toSeekableInputStream();
                    return new DiskCacheSeekableInputStream(stream, diskCache, key, diskCacheEntry);
                } catch (Exception e) {
                    DiskCacheSeekableInputStream.unpinAndCleanupOrphan(diskCache, key, diskCacheEntry);
                    return null;
                }
            } else {
                return null;
            }
        }

        @Override
        public DiskCacheEntry getDiskCacheEntry(String key, Function<String, DiskCacheEntry> mappingFunction) {
            return diskCache.get(key, mappingFunction);
        }
    }

    public static class DiskCacheSeekableInputStream extends SeekableInputStream {
        private final SeekableInputStream stream;
        private final Cache<String, DiskCacheEntry> diskCache;
        private final String key;
        private final DiskCacheEntry entry;

        DiskCacheSeekableInputStream(SeekableInputStream stream, Cache<String, DiskCacheEntry> diskCache,
                                     String key, DiskCacheEntry entry) {
            this.stream = stream;
            this.diskCache = diskCache;
            this.key = key;
            this.entry = entry;
        }

        @Override
        public void close() throws IOException {
            try {
                stream.close();
            } finally {
                unpinAndCleanupOrphan(diskCache, key, entry);
            }
        }

        static void unpinAndCleanupOrphan(Cache<String, DiskCacheEntry> diskCache, String key, DiskCacheEntry entry) {
            int remaining = entry.unpin();
            LOG.debug("diskCache unpin: key={}, useCount={}, size={}MB, stats=[{}]",
                    key, remaining, entry.length >> 20, diskCache.stats());
            if (remaining == 0) {
                // Only delete if *our specific entry* is no longer in the cache.
                // diskCache.asMap().get(key) == null  -> evicted, no replacement -> safe to delete
                // diskCache.asMap().get(key) == entry -> still live -> skip, Caffeine handles it
                // diskCache.asMap().get(key) is a NEW object -> evicted + replaced -> DON'T delete new file
                DiskCacheEntry current = diskCache.asMap().get(key);
                if (current == null) {
                    IOUtil.deleteLocalFileWithRemotePath(key);
                    LOG.warn("diskCache cleaning up orphaned file for evicted-while-pinned entry: key={}", key);
                }
                // if current != null && current != entry: new entry loaded, skip deletion
            }
        }

        @Override
        public long getPos() throws IOException {
            return stream.getPos();
        }

        @Override
        public void seek(long newPos) throws IOException {
            stream.seek(newPos);
        }

        @Override
        public int read() throws IOException {
            return stream.read();
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            return stream.read(b, off, len);
        }

        public int read(ByteBuffer buf) throws IOException {
            return stream.read(buf.array());
        }
    }

    private static class CachingInputFile implements InputFile {
        private final ContentCache contentCache;
        private final InputFile wrappedInputFile;
        private final String location;
        // Length supplied by the caller or learned by the first stat, -1 if unknown. Kept so one open does
        // not stat the object twice (once to decide to cache it, once more to fill the entry).
        private volatile long knownLength;

        private CachingInputFile(ContentCache cache, InputFile inFile, String location, long knownLength) {
            this.contentCache = cache;
            this.wrappedInputFile = inFile;
            this.location = location;
            this.knownLength = knownLength;
        }

        @Override
        public long getLength() {
            if (knownLength >= 0) {
                return knownLength;
            }
            long len = contentCache.getLength(location());
            if (len != -1) {
                return len;
            }
            // Not in the cache, so the size is a stat against storage. This is the door iceberg's own
            // planning goes through -- manifest lists, manifests, metadata.json -- and it is reached
            // through the FileIO the catalogs install, not through MetadataMgr.
            BlockingCallValidator.validateNotUnderLock("remote-storage");
            IcebergPlanningIoStats stats = IcebergPlanningIoStats.current();
            long start = System.nanoTime();
            try {
                len = wrappedInputFile.getLength();
            } finally {
                // A HEAD that fails (a timeout after retries, a denial) is the one a slow planning must show.
                if (stats != null) {
                    stats.recordHead(System.nanoTime() - start, location());
                }
            }
            knownLength = len;
            return len;
        }

        @Override
        public SeekableInputStream newStream() {
            try {
                // read-through cache if file length is less than or equal to maximum length allowed to cache.
                // do not cache metadata json files because the name could be same, like "v1.metadata.json"
                // when re-create table with same name.
                // The length is asked last: without a known length it is a stat against storage, which is
                // wasted when the file could not be cached anyway -- in particular when the cache is off
                // (iceberg_metadata_cache_max_entry_size = 0, the default).
                Path path = new Path(wrappedInputFile.location());
                if (contentCache.maxContentLength() > 0 &&
                        !HADOOP_CATALOG_METADATA_JSON_PATTERN.matcher(path.getName()).matches() &&
                        getLength() <= contentCache.maxContentLength()) {
                    return cachedStream();
                }

                // fallback to non-caching input stream.
                BlockingCallValidator.validateNotUnderLock("remote-storage");
                return openRemoteStream();
            } catch (FileNotFoundException e) {
                throw new NotFoundException(e, "Failed to open input stream for file: %s", wrappedInputFile.location());
            } catch (IOException e) {
                throw new UncheckedIOException(
                        String.format("Failed to open input stream for file: %s", wrappedInputFile.location()), e);
            }
        }

        @Override
        public String location() {
            return location;
        }

        @Override
        public boolean exists() {
            if (contentCache.exists(location())) {
                return true;
            }
            BlockingCallValidator.validateNotUnderLock("remote-storage");
            IcebergPlanningIoStats stats = IcebergPlanningIoStats.current();
            long start = System.nanoTime();
            try {
                return wrappedInputFile.exists();
            } finally {
                if (stats != null) {
                    stats.recordHead(System.nanoTime() - start, location());
                }
            }
        }

        private CacheEntry newCacheEntry() {
            SeekableInputStream stream = null;
            try {
                long fileLength = getLength();
                long totalBytesToRead = fileLength;
                if (contentCache.isExistOnDiskCache(location())) {
                    LOG.debug(location() + " hit on disk cache");
                    stream = contentCache.getDiskSeekableStream(location());
                    if (stream == null) {
                        LOG.debug(location() + " load from remote");
                        BlockingCallValidator.validateNotUnderLock("remote-storage");
                        stream = openRemoteStream();
                    }
                } else {
                    LOG.debug(location() + " load from remote");
                    // The content cache's loader, so a hit never reaches here; the disk-cache branch above
                    // is local until its stream comes back null.
                    BlockingCallValidator.validateNotUnderLock("remote-storage");
                    stream = openRemoteStream();
                }
                List<ByteBuffer> buffers = Lists.newArrayList();

                while (totalBytesToRead > 0) {
                    // read the stream in 4MB chunk
                    int bytesToRead = (int) Math.min(BUFFER_CHUNK_SIZE, totalBytesToRead);
                    byte[] buf = new byte[bytesToRead];
                    int bytesRead = IOUtil.readRemaining(stream, buf, 0, bytesToRead);
                    totalBytesToRead -= bytesRead;

                    if (bytesRead < bytesToRead) {
                        // Read less than it should be, possibly hitting EOF.
                        // Set smaller ByteBuffer limit and break out of the loop.
                        buffers.add(ByteBuffer.wrap(buf, 0, bytesRead));
                        break;
                    } else {
                        buffers.add(ByteBuffer.wrap(buf));
                    }
                }

                stream.close();
                return new CacheEntry(fileLength - totalBytesToRead, buffers);
            } catch (IOException ex) {
                if (stream != null) {
                    IOUtil.closeInputStreamIgnoreException(stream);
                }
                throw new UncheckedIOException(ex);
            } catch (RuntimeException ex) {
                // Storage clients fail unchecked too (the AWS SDK does): close the stream all the same, so it does
                // not leak and the planning I/O of the failed read is counted.
                if (stream != null) {
                    IOUtil.closeInputStreamIgnoreException(stream);
                }
                throw ex;
            }
        }

        private SeekableInputStream cachedStream() throws IOException {
            try {
                CacheEntry entry = contentCache.get(location(), k -> newCacheEntry());
                Preconditions.checkNotNull(entry, "CacheEntry should not be null when there is no RuntimeException occurs");
                return ByteBufferInputStream.wrap(entry.buffers);
            } catch (UncheckedIOException ex) {
                LockInvariantViolationException.rethrowIfRefusal(ex);
                throw ex.getCause();
            } catch (RuntimeException ex) {
                // newCacheEntry is the loader, so a refusal raised in it surfaces here. Rethrown as itself:
                // wrapped into an IOException it would read as a storage failure, and the lock violation
                // -- the thing that actually happened -- would be gone.
                LockInvariantViolationException.rethrowIfRefusal(ex);
                throw new IOException("Caught an error while reading through cache", ex);
            }
        }

        // A stream from storage. When a planning is being measured, the stream is timed for that planning: one
        // GET, whose time is spent inside the stream's calls.
        private SeekableInputStream openRemoteStream() {
            IcebergPlanningIoStats stats = IcebergPlanningIoStats.current();
            if (stats == null) {
                return wrappedInputFile.newStream();
            }
            long start = System.nanoTime();
            SeekableInputStream stream;
            try {
                stream = wrappedInputFile.newStream();
            } catch (RuntimeException e) {
                stats.recordGet(System.nanoTime() - start, location());
                throw e;
            }
            return PlanningIoTimedInputStream.wrap(stream, stats, location(), System.nanoTime() - start);
        }

        @Override
        public String toString() {
            return location();
        }
    }
}
