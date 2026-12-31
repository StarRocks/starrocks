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

import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.CloudConfigurationFactory;
import com.starrocks.credential.CloudType;
import com.starrocks.thrift.TCloudConfiguration;
import org.apache.hadoop.conf.Configuration;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** FE metadata equivalent of the native Lance reader's catalog credential mapping. */
final class LanceStorageOptions {
    private LanceStorageOptions() {
    }

    static CloudConfiguration buildCloudConfiguration(Map<String, String> properties) {
        Map<String, String> explicit = new HashMap<>();
        properties.forEach((key, value) -> {
            if (value != null && !value.isEmpty()) {
                explicit.put(key, value);
            }
        });
        // Validate before the shared factory can discard incomplete credentials and return DEFAULT.
        boolean accessKey = explicit.containsKey("aws.s3.access_key");
        boolean secretKey = explicit.containsKey("aws.s3.secret_key");
        if (accessKey != secretKey || explicit.containsKey("aws.s3.session_token") && !accessKey) {
            throw new StarRocksConnectorException("Lance S3 access key and secret key must be supplied together; "
                    + "a session token also requires both keys");
        }
        aws(explicit, new HashMap<>());
        CloudConfiguration configuration = CloudConfigurationFactory.buildCloudConfigurationForStorage(properties);
        if (configuration.getCloudType() == CloudType.DEFAULT && explicit.entrySet().stream()
                .anyMatch(entry -> entry.getKey().startsWith("azure.") && !"false".equalsIgnoreCase(entry.getValue()))) {
            throw new StarRocksConnectorException("Incomplete or unsupported Lance Azure credentials");
        }
        return configuration;
    }

    static Map<String, String> from(String warehouse, CloudConfiguration configuration) {
        TCloudConfiguration thrift = new TCloudConfiguration();
        configuration.toThrift(thrift);
        Map<String, String> cloud = new HashMap<>();
        thrift.getCloud_properties().forEach((key, value) -> {
            // Match the BE FFI boundary, which omits empty cloud properties.
            if (value != null && !value.isEmpty()) {
                cloud.put(key, value);
            }
        });
        Map<String, String> options = new HashMap<>();
        switch (thrift.getCloud_type()) {
            case DEFAULT:
                break;
            case AWS:
                aws(cloud, options);
                break;
            case AZURE:
                azure(warehouse, cloud, options);
                break;
            default:
                throw new StarRocksConnectorException("Unsupported Lance catalog cloud configuration");
        }
        return options;
    }

    private static void copy(Map<String, String> source, String key, Map<String, String> target, String option) {
        if (source.containsKey(key)) {
            target.put(option, source.get(key));
        }
    }

    private static boolean flag(Map<String, String> cloud, String key) {
        return Boolean.parseBoolean(cloud.get(key));
    }

    private static void aws(Map<String, String> cloud, Map<String, String> options) {
        if (List.of("aws.s3.iam_role_arn", "aws.s3.external_id", "aws.s3.sts.endpoint", "aws.s3.sts.region")
                .stream().anyMatch(cloud::containsKey)
                || flag(cloud, "aws.s3.use_instance_profile") || flag(cloud, "aws.s3.use_web_identity_token_file")) {
            throw new StarRocksConnectorException("Use the native default credential chain for Lance identity credentials; "
                    + "catalog-configured AWS role assumption is unsupported");
        }
        if (!flag(cloud, "aws.s3.use_aws_sdk_default_behavior")) {
            if (cloud.containsKey("aws.s3.access_key") != cloud.containsKey("aws.s3.secret_key")) {
                throw new StarRocksConnectorException("Lance S3 access key and secret key must be supplied together");
            }
            copy(cloud, "aws.s3.access_key", options, "aws_access_key_id");
            copy(cloud, "aws.s3.secret_key", options, "aws_secret_access_key");
            copy(cloud, "aws.s3.session_token", options, "aws_session_token");
        }
        copy(cloud, "aws.s3.region", options, "aws_region");
        if (cloud.containsKey("aws.s3.endpoint")) {
            String endpoint = cloud.get("aws.s3.endpoint");
            if (!endpoint.contains("://")) {
                endpoint = ("false".equalsIgnoreCase(cloud.get("aws.s3.enable_ssl")) ? "http://" : "https://") + endpoint;
            }
            options.put("aws_endpoint", endpoint);
            if (endpoint.startsWith("http://")) {
                options.put("aws_allow_http", "true");
            }
        }
        if (cloud.containsKey("aws.s3.enable_path_style_access")) {
            options.put("aws_virtual_hosted_style_request", String.valueOf(!flag(cloud, "aws.s3.enable_path_style_access")));
        }
    }

    private static String scoped(Map<String, String> cloud, String key, String host) {
        return cloud.getOrDefault(key + "." + host, cloud.get(key));
    }

    private static void azure(String warehouse, Map<String, String> cloud, Map<String, String> options) {
        URI uri = URI.create(warehouse);
        String host = uri.getHost();
        if (!List.of("abfs", "abfss", "wasb", "wasbs").contains(uri.getScheme()) || uri.getUserInfo() == null
                || host == null || !(host.endsWith(".dfs.core.windows.net") || host.endsWith(".blob.core.windows.net"))) {
            throw new StarRocksConnectorException("Lance Azure credentials require an account-qualified abfss or wasbs URI");
        }
        String account = host.substring(0, host.indexOf('.'));
        String blob = account + ".blob.core.windows.net";
        options.put("azure_storage_account_name", account);
        String key = scoped(cloud, "fs.azure.account.key", host);
        if (key == null) {
            key = scoped(cloud, "fs.azure.account.key", blob);
        }
        if (key == null) {
            key = cloud.get("azure.blob.shared_key");
        }
        String sas = scoped(cloud, "fs.azure.sas.fixed.token", host);
        if (sas == null) {
            sas = cloud.get("fs.azure.sas." + uri.getUserInfo() + "." + blob);
        }
        if (sas == null) {
            sas = cloud.get("azure.blob.sas_token");
        }
        if (key != null) {
            options.put("azure_storage_account_key", key);
        } else if (sas != null) {
            options.put("azure_storage_sas_key", sas.replaceFirst("^\\?+", ""));
        } else if (cloud.containsKey("azure.blob.oauth2_client_id")) {
            // Native Blob configuration emits only the client ID for a user-assigned identity.
            // A service principal emits all three fields; reject partial credentials.
            if (cloud.containsKey("azure.blob.oauth2_client_secret") != cloud.containsKey("azure.blob.oauth2_tenant_id")) {
                throw new StarRocksConnectorException("Incomplete Lance Azure Blob OAuth credentials");
            }
            copy(cloud, "azure.blob.oauth2_client_id", options, "azure_storage_client_id");
            copy(cloud, "azure.blob.oauth2_client_secret", options, "azure_storage_client_secret");
            copy(cloud, "azure.blob.oauth2_tenant_id", options, "azure_storage_tenant_id");
        } else {
            String provider = scoped(cloud, "fs.azure.account.oauth.provider.type", host);
            if (provider == null) {
                throw new StarRocksConnectorException("Unsupported or mismatched Lance Azure credentials");
            }
            String clientId = scoped(cloud, "fs.azure.account.oauth2.client.id", host);
            if (clientId != null) {
                options.put("azure_storage_client_id", clientId);
            }
            if (provider.endsWith(".MsiTokenProvider")) {
                return;
            }
            String endpoint = scoped(cloud, "fs.azure.account.oauth2.client.endpoint", host);
            String secret = scoped(cloud, "fs.azure.account.oauth2.client.secret", host);
            if (!provider.endsWith(".ClientCredsTokenProvider") || clientId == null || endpoint == null || secret == null) {
                throw new StarRocksConnectorException("Unsupported or incomplete Lance Azure OAuth credentials");
            }
            URI authority = URI.create(endpoint);
            String[] path = authority.getPath().split("/");
            if (!"https".equals(authority.getScheme()) || !"login.microsoftonline.com".equals(authority.getHost())
                    || path.length < 2 || path[1].isEmpty()) {
                throw new StarRocksConnectorException("Unsupported Lance Azure OAuth authority");
            }
            options.put("azure_storage_tenant_id", path[1]);
            options.put("azure_storage_client_secret", secret);
        }
    }

    static Configuration buildHadoopConfiguration(String warehouse, CloudConfiguration configuration) {
        Configuration conf = new HdfsEnvironment(configuration).getConfiguration();
        if (configuration.getCloudType() != CloudType.AZURE) {
            return conf;
        }

        // Use the same account, credential precedence and SAS normalization as the dataset reader.
        Map<String, String> options = from(warehouse, configuration);
        URI uri = URI.create(warehouse);
        boolean abfs = "abfs".equals(uri.getScheme()) || "abfss".equals(uri.getScheme());
        String host = uri.getHost();
        String key = options.get("azure_storage_account_key");
        String sas = options.get("azure_storage_sas_key");
        if (key != null) {
            if (abfs) {
                conf.set("fs.azure.account.auth.type." + host, "SharedKey");
            }
            conf.set("fs.azure.account.key." + host, key);
        } else if (sas != null) {
            if (abfs) {
                conf.set("fs.azure.account.auth.type." + host, "SAS");
                conf.set("fs.azure.sas.fixed.token." + host, sas);
            } else {
                conf.set("fs.azure.sas." + uri.getUserInfo() + "." + host, sas);
            }
        } else if (conf.get("azure.blob.oauth2_client_id") != null) {
            // Native Blob OAuth needs an ABFS provider. ADLS2 already configures its own provider.
            String dfsHost = options.get("azure_storage_account_name") + ".dfs.core.windows.net";
            conf.set("fs.azure.account.auth.type." + dfsHost, "OAuth");
            conf.set("fs.azure.account.oauth2.client.id." + dfsHost, options.get("azure_storage_client_id"));
            if (options.containsKey("azure_storage_client_secret")) {
                conf.set("fs.azure.account.oauth.provider.type." + dfsHost,
                        "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider");
                conf.set("fs.azure.account.oauth2.client.secret." + dfsHost, options.get("azure_storage_client_secret"));
                conf.set("fs.azure.account.oauth2.client.endpoint." + dfsHost,
                        "https://login.microsoftonline.com/" + options.get("azure_storage_tenant_id") + "/oauth2/token");
            } else {
                conf.set("fs.azure.account.oauth.provider.type." + dfsHost,
                        "org.apache.hadoop.fs.azurebfs.oauth2.MsiTokenProvider");
            }
        }
        return conf;
    }

    static URI toHadoopListingUri(URI locationUri, Configuration conf) throws URISyntaxException {
        String scheme = locationUri.getScheme();
        String host = locationUri.getHost();
        if (scheme == null || !("wasb".equalsIgnoreCase(scheme) || "wasbs".equalsIgnoreCase(scheme))
                || host == null || !host.endsWith(".blob.core.windows.net")) {
            return locationUri;
        }
        String container = locationUri.getUserInfo();
        boolean hasWasbCred = conf.get("fs.azure.account.key." + host) != null
                || (container != null && !container.isEmpty()
                && conf.get("fs.azure.sas." + container + "." + host) != null);
        if (hasWasbCred) {
            return locationUri;
        }
        String account = host.substring(0, host.indexOf('.'));
        String dfsHost = account + ".dfs.core.windows.net";
        if (!"OAuth".equals(conf.get("fs.azure.account.auth.type." + dfsHost))) {
            return locationUri;
        }
        String abfsScheme = "wasbs".equalsIgnoreCase(scheme) ? "abfss" : "abfs";
        return new URI(abfsScheme, locationUri.getUserInfo(), dfsHost, locationUri.getPort(),
                locationUri.getPath(), null, null);
    }
}
