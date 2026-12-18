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

package com.starrocks.connector.delta;

import com.google.common.base.Strings;
import com.starrocks.connector.exception.StarRocksConnectorException;
import org.apache.hadoop.conf.Configuration;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * What a Delta Lake write needs from the storage: the log store that creates a log file atomically, and the check that
 * the location is on a store that honours a conditional create.
 *
 * <p>Hadoop S3A reports the conditional-create capability from {@code fs.s3a.create.conditional.enabled} alone, so it
 * cannot tell whether the endpoint honours {@code If-None-Match: *}. The check therefore looks at the configuration the
 * table is read with: the scheme, the bucket kind and the endpoint.
 */
public final class DeltaLakeWriteSupport {
    static final String LOG_STORE_IMPL = "io.delta.storage.S3LogStore";
    static final Set<String> S3_SCHEMES = Set.of("s3", "s3a", "s3n");
    static final String CONDITIONAL_CREATE_KEY = "fs.s3a.create.conditional.enabled";
    static final String ENDPOINT_KEY = "fs.s3a.endpoint";
    private static final String BUCKET_KEY_PREFIX = "fs.s3a.bucket.";
    private static final String EXPRESS_BUCKET_SUFFIX = "--x-s3";

    // s3.amazonaws.com, s3.<region>.amazonaws.com, s3-<region>.amazonaws.com and their FIPS and dual-stack forms,
    // and the amazonaws.com.cn partition. S3 Express (s3express-...) and VPC endpoint names do not match.
    private static final Pattern AWS_ENDPOINT = Pattern.compile(
            "s3(-fips)?(\\.dualstack)?((\\.|-)[a-z]{2}(-[a-z]+)+-\\d+)?\\.amazonaws\\.com(\\.cn)?");

    private DeltaLakeWriteSupport() {
    }

    /**
     * Refuses the write when the log store the commit selects by name is missing, as with a Delta Kernel older than
     * 4.5, instead of failing at commit after the data files were written.
     */
    static void checkLogStoreAvailable(String className) {
        try {
            Class.forName(className, false, DeltaLakeWriteSupport.class.getClassLoader());
        } catch (ClassNotFoundException | LinkageError e) {
            throw refuse("the Delta log store %s is not on the FE classpath; writing Delta Lake tables needs "
                    + "Delta Kernel 4.5 or later", className);
        }
    }

    /** Selects the conditional-write S3 log store for the S3 schemes, explicitly: it fails and never falls back. */
    static void selectS3LogStore(Configuration conf) {
        for (String scheme : S3_SCHEMES) {
            conf.set("io.delta.kernel.logStore." + scheme + ".impl", LOG_STORE_IMPL);
        }
    }

    /**
     * Refuses a location the Delta commit cannot be made atomic on.
     *
     * @param conf             the Hadoop configuration the table is read and written with
     * @param location         the table location
     * @param allowedEndpoints the administrator's list of verified S3-compatible endpoints, comma-separated
     */
    public static void checkS3Location(Configuration conf, String location, String allowedEndpoints) {
        URI uri;
        try {
            uri = new URI(Strings.nullToEmpty(location));
        } catch (Exception e) {
            throw refuse("the table location '%s' is not a valid URI", location);
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!S3_SCHEMES.contains(scheme)) {
            throw refuse("only tables on AWS S3 (s3, s3a or s3n locations) can be written, but the location is '%s'",
                    location);
        }
        String bucket = uri.getHost() == null ? uri.getAuthority() : uri.getHost();
        if (Strings.isNullOrEmpty(bucket)) {
            throw refuse("the table location '%s' has no bucket", location);
        }
        if (bucket.endsWith(EXPRESS_BUCKET_SUFFIX)) {
            throw refuse("S3 Express directory buckets are not supported, but the bucket is '%s'", bucket);
        }
        if (!conf.getBoolean(CONDITIONAL_CREATE_KEY, true)
                || !conf.getBoolean(BUCKET_KEY_PREFIX + bucket + ".create.conditional.enabled", true)) {
            throw refuse("%s is turned off for the bucket '%s'; the commit needs conditional create",
                    CONDITIONAL_CREATE_KEY, bucket);
        }
        String endpoint = conf.get(BUCKET_KEY_PREFIX + bucket + ".endpoint");
        if (Strings.isNullOrEmpty(endpoint)) {
            endpoint = conf.get(ENDPOINT_KEY);
        }
        if (Strings.isNullOrEmpty(endpoint)) {
            return;
        }
        String normalized = normalizeEndpoint(endpoint);
        if (isAwsEndpoint(normalized) || parseEndpoints(allowedEndpoints).contains(normalized)
                || parseEndpoints(allowedEndpoints).contains(hostOf(normalized))) {
            return;
        }
        throw refuse("the S3 endpoint '%s' is not AWS S3, so the Delta commit cannot be assumed atomic. If this store "
                + "is verified to honour If-None-Match on PUT, add it to the FE config "
                + "delta_lake_write_allowed_s3_endpoints", endpoint);
    }

    static boolean isAwsEndpoint(String normalizedEndpoint) {
        return AWS_ENDPOINT.matcher(hostOf(normalizedEndpoint)).matches();
    }

    /** Lower case, without scheme, path or trailing slash: {@code host} or {@code host:port}. */
    static String normalizeEndpoint(String endpoint) {
        String value = endpoint.trim().toLowerCase(Locale.ROOT);
        int scheme = value.indexOf("://");
        if (scheme >= 0) {
            value = value.substring(scheme + 3);
        }
        int slash = value.indexOf('/');
        if (slash >= 0) {
            value = value.substring(0, slash);
        }
        return value;
    }

    private static String hostOf(String normalizedEndpoint) {
        int colon = normalizedEndpoint.lastIndexOf(':');
        return colon > 0 ? normalizedEndpoint.substring(0, colon) : normalizedEndpoint;
    }

    static List<String> parseEndpoints(String csv) {
        List<String> endpoints = new ArrayList<>();
        if (csv != null) {
            for (String part : csv.split(",")) {
                if (!part.trim().isEmpty()) {
                    endpoints.add(normalizeEndpoint(part));
                }
            }
        }
        return endpoints;
    }

    static StarRocksConnectorException refuse(String format, Object... args) {
        return new StarRocksConnectorException("Cannot write the Delta Lake table: " + String.format(format, args));
    }
}
