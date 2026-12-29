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

package com.starrocks.connector.hadoop;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.security.PrivilegedAction;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public class HadoopExt {
    private static final Logger LOGGER =
            LoggerFactory.getLogger(HadoopExt.class);
    private static final HadoopExt INSTANCE = new HadoopExt();
    public static final String LOGGER_MESSAGE_PREFIX = "[hadoop-ext]";

    public static final String HADOOP_CONFIG_RESOURCES = "hadoop.config.resources";
    public static final String HADOOP_RUNTIME_JARS = "hadoop.runtime.jars";
    public static final String HADOOP_CLOUD_CONFIGURATION_STRING = "hadoop.cloud.configuration.string";
    public static final String HADOOP_USERNAME = "hadoop.username";
    // Prefix of the credential fingerprint entries a caller writes into the Configuration (e.g. the
    // Iceberg FileIO writes a digest of the final gs/azure auth settings, vended tokens included). The
    // entries join the FileSystem cache key next to the cloud configuration string; a Configuration
    // carrying them is cached even when fs.<scheme>.impl.disable.cache is set, and its cache entries are
    // evicted once idle. Values must be digests, never the credentials themselves.
    public static final String HADOOP_DYNAMIC_CREDENTIAL_PREFIX = "hadoop.dynamic.cred.";
    public static final String S3A_INPUT_STREAM_TYPE = "fs.s3a.input.stream.type";
    public static final String S3A_INPUT_STREAM_TYPE_CLASSIC = "classic";

    public static HadoopExt getInstance() {
        return INSTANCE;
    }

    public void rewriteConfiguration(Configuration conf) {
        // The hadoop-aws 3.4.3 default, analytics, keeps state for every object read until the FileSystem is closed,
        // and cached FileSystems live as long as the process.
        conf.setIfUnset(S3A_INPUT_STREAM_TYPE, S3A_INPUT_STREAM_TYPE_CLASSIC);
    }

    public FileSystem bindUGIToFileSystem(FileSystem fs, UserGroupInformation ugi) {
        return fs;
    }

    public String getCloudConfString(Configuration conf) {
        return conf.get(HADOOP_CLOUD_CONFIGURATION_STRING, "");
    }

    public String getCredentialFingerprint(Configuration conf) {
        Map<String, String> entries = conf.getPropsWithPrefix(HADOOP_DYNAMIC_CREDENTIAL_PREFIX);
        if (entries.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> e : new TreeMap<>(entries).entrySet()) {
            sb.append(e.getKey()).append('=').append(e.getValue()).append(';');
        }
        return sb.toString();
    }

    private static final Map<List<String>, Integer> ACTIVE_FILE_SYSTEM_ACCESS = new HashMap<>();

    // Acquire before looking up a FileSystem; release only after its streams/iterators are closed.
    // The cache checks under its own lock, so a lookup racing with eviction gets a new instance.
    public FileSystemAccess acquireFileSystemAccess(Configuration conf) {
        String fingerprint = getCredentialFingerprint(conf);
        List<String> key = fingerprint.isEmpty() ? null : List.of(getCloudConfString(conf), fingerprint);
        synchronized (ACTIVE_FILE_SYSTEM_ACCESS) {
            if (key != null) {
                ACTIVE_FILE_SYSTEM_ACCESS.merge(key, 1, Integer::sum);
            }
        }
        return new FileSystemAccess(key);
    }

    public boolean hasActiveFileSystemAccess(String cloudConf, String fingerprint) {
        synchronized (ACTIVE_FILE_SYSTEM_ACCESS) {
            return ACTIVE_FILE_SYSTEM_ACCESS.containsKey(List.of(cloudConf, fingerprint));
        }
    }

    public static final class FileSystemAccess implements Closeable {
        private List<String> key;

        private FileSystemAccess(List<String> key) {
            this.key = key;
        }

        @Override
        public void close() {
            synchronized (ACTIVE_FILE_SYSTEM_ACCESS) {
                if (key != null) {
                    ACTIVE_FILE_SYSTEM_ACCESS.compute(key, (ignored, count) -> count == 1 ? null : count - 1);
                    key = null;
                }
            }
        }
    }

    public UserGroupInformation getHMSUGI(Configuration conf) {
        return null;
    }

    public UserGroupInformation getHDFSUGI(Configuration conf) {
        return null;
    }

    public <R, E extends Exception> R doAs(UserGroupInformation ugi, GenericExceptionAction<R, E> action) throws E {
        if (ugi == null) {
            return action.run();
        }
        return executeActionInDoAs(ugi, action);
    }

    static <R, E extends Exception> R executeActionInDoAs(UserGroupInformation userGroupInformation,
                                                          GenericExceptionAction<R, E> action) throws E {
        return userGroupInformation.doAs((PrivilegedAction<ResultOrException<R, E>>) () -> {
            try {
                return new ResultOrException<>(action.run(), null);
            } catch (Throwable e) {
                return new ResultOrException<>(null, e);
            }
        }).get();
    }

    private static class ResultOrException<T, E extends Exception> {
        private final T result;
        private final Throwable exception;

        public ResultOrException(T result, Throwable exception) {
            this.result = result;
            this.exception = exception;
        }

        @SuppressWarnings("unchecked")
        public T get()
                throws E {
            if (exception != null) {
                if (exception instanceof Error) {
                    throw (Error) exception;
                }
                if (exception instanceof RuntimeException) {
                    throw (RuntimeException) exception;
                }
                throw (E) exception;
            }
            return result;
        }
    }
}