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

package com.starrocks.server;

import com.google.common.collect.Lists;
import com.google.gson.stream.JsonReader;
import com.staros.client.StarClientException;
import com.staros.proto.FileCacheInfo;
import com.staros.proto.FilePathInfo;
import com.staros.proto.FileStoreInfo;
import com.starrocks.catalog.CatalogRecycleBin;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletMeta;
import com.starrocks.common.AlreadyExistsException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.ExceptionChecker;
import com.starrocks.common.InvalidConfException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.connector.share.credential.CloudConfigurationConstants;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.aws.AwsCloudConfiguration;
import com.starrocks.lake.LakeTable;
import com.starrocks.lake.LakeTablet;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.lake.snapshot.ClusterSnapshotMgr;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.metablock.SRMetaBlockEOFException;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.storagevolume.StorageVolume;
import com.starrocks.thrift.TStorageMedium;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.wildfly.common.Assert;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static com.starrocks.connector.share.credential.CloudConfigurationConstants.AWS_S3_ACCESS_KEY;
import static com.starrocks.connector.share.credential.CloudConfigurationConstants.AWS_S3_ENDPOINT;
import static com.starrocks.connector.share.credential.CloudConfigurationConstants.AWS_S3_EXTERNAL_ID;
import static com.starrocks.connector.share.credential.CloudConfigurationConstants.AWS_S3_IAM_ROLE_ARN;
import static com.starrocks.connector.share.credential.CloudConfigurationConstants.AWS_S3_REGION;
import static com.starrocks.connector.share.credential.CloudConfigurationConstants.AWS_S3_SECRET_KEY;
import static com.starrocks.connector.share.credential.CloudConfigurationConstants.AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR;
import static com.starrocks.connector.share.credential.CloudConfigurationConstants.AWS_S3_USE_INSTANCE_PROFILE;
import static com.starrocks.connector.share.credential.CloudConfigurationConstants.AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE;

public class SharedDataStorageVolumeMgrTest {
    @Mocked
    private StarOSAgent starOSAgent;

    @BeforeEach
    public void setUp() {
        UtFrameUtils.setUpForPersistTest();

        Config.cloud_native_storage_type = "S3";
        Config.aws_s3_access_key = "access_key";
        Config.aws_s3_secret_key = "secret_key";
        Config.aws_s3_region = "region";
        Config.aws_s3_endpoint = "endpoint";
        Config.aws_s3_path = "default-bucket/1";
        Config.enable_load_volume_from_conf = true;
        Config.enable_storage_volume_access_check = true;

        new MockUp<GlobalStateMgr>() {
            @Mock
            public StarOSAgent getStarOSAgent() {
                return starOSAgent;
            }
        };

        new MockUp<StarOSAgent>() {
            Map<String, FileStoreInfo> fileStores = new HashMap<>();
            private long id = 1;

            @Mock
            public String addFileStore(FileStoreInfo fsInfo) {
                if (fsInfo.getFsKey().isEmpty()) {
                    fsInfo = fsInfo.toBuilder().setFsKey(String.valueOf(id++)).build();
                }
                fileStores.put(fsInfo.getFsKey(), fsInfo);
                return fsInfo.getFsKey();
            }

            @Mock
            public void removeFileStoreByName(String fsName) throws DdlException {
                FileStoreInfo fsInfo = getFileStoreByName(fsName);
                if (fsInfo == null) {
                    throw new DdlException("Failed to remove file store");
                }
                fileStores.remove(fsInfo.getFsKey());
            }

            @Mock
            public FileStoreInfo getFileStoreByName(String fsName) {
                for (FileStoreInfo fsInfo : fileStores.values()) {
                    if (fsInfo.getFsName().equals(fsName)) {
                        return fsInfo;
                    }
                }
                return null;
            }

            @Mock
            public FileStoreInfo getFileStore(String fsKey) {
                return fileStores.get(fsKey);
            }

            @Mock
            public void updateFileStore(FileStoreInfo fsInfo) {
                fileStores.get(fsInfo.getFsKey());
                fileStores.put(fsInfo.getFsKey(), fsInfo);
            }
        };
    }

    @AfterEach
    public void tearDown() {
        UtFrameUtils.tearDownForPersisTest();

        Config.cloud_native_storage_type = "S3";
        Config.aws_s3_access_key = "";
        Config.aws_s3_secret_key = "";
        Config.aws_s3_region = "";
        Config.aws_s3_endpoint = "";
        Config.aws_s3_path = "";
        Config.enable_load_volume_from_conf = false;
        Config.enable_storage_volume_access_check = true;
    }

    @Test
    public void testStorageVolumeCRUD() throws AlreadyExistsException, DdlException, MetaNotFoundException {
        String svName = "test";
        String svName1 = "test1";
        // create
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put("aaa", "bbb");
        storageParams.put(AWS_S3_REGION, "region");
        Assertions.assertThrows(DdlException.class,
                () -> svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), ""));
        storageParams.remove("aaa");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        String svKey = svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        Assertions.assertEquals(true, svm.exists(svName));
        Assertions.assertEquals(svName, svm.getStorageVolumeName(svKey));
        StorageVolume sv = svm.getStorageVolumeByName(svName);
        CloudConfiguration cloudConfiguration = sv.getCloudConfiguration();
        Assertions.assertEquals("region", ((AwsCloudConfiguration) cloudConfiguration).getAwsCloudCredential()
                .getRegion());
        Assertions.assertEquals("endpoint", ((AwsCloudConfiguration) cloudConfiguration).getAwsCloudCredential()
                .getEndpoint());
        StorageVolume sv1 = svm.getStorageVolume(sv.getId());
        Assertions.assertEquals(sv1.getId(), sv.getId());
        try {
            svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
            Assertions.fail();
        } catch (AlreadyExistsException e) {
            Assertions.assertTrue(e.getMessage().contains("Storage volume 'test' already exists"));
        }

        // update
        storageParams.put(AWS_S3_REGION, "region1");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint1");
        storageParams.put(AWS_S3_ACCESS_KEY, "ak");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        Assertions.assertThrows(MetaNotFoundException.class, () ->
                svm.updateStorageVolume(svName1, null, null, storageParams, Optional.of(true), "test update"));
        storageParams.put("aaa", "bbb");
        Assertions.assertThrows(DdlException.class, () ->
                svm.updateStorageVolume(svName, null, null, storageParams, Optional.of(true), "test update"));
        storageParams.remove("aaa");
        svm.updateStorageVolume(svName, null, null, storageParams, Optional.of(true), "test update");
        sv = svm.getStorageVolumeByName(svName);
        cloudConfiguration = sv.getCloudConfiguration();
        Assertions.assertEquals("region1", ((AwsCloudConfiguration) cloudConfiguration).getAwsCloudCredential()
                .getRegion());
        Assertions.assertEquals("endpoint1", ((AwsCloudConfiguration) cloudConfiguration).getAwsCloudCredential()
                .getEndpoint());
        Assertions.assertEquals("test update", sv.getComment());
        Assertions.assertEquals(true, sv.getEnabled());

        // set default storage volume
        try {
            svm.setDefaultStorageVolume(svName1);
            Assertions.fail();
        } catch (IllegalStateException e) {
            Assertions.assertTrue(e.getMessage().contains("Storage volume 'test1' does not exist"));
        }
        svm.setDefaultStorageVolume(svName);
        Assertions.assertEquals(sv.getId(), svm.getDefaultStorageVolumeId());

        Throwable ex = Assertions.assertThrows(IllegalStateException.class,
                () -> svm.updateStorageVolume(svName, null, null, storageParams, Optional.of(false), ""));
        Assertions.assertEquals("Default volume can not be disabled", ex.getMessage());

        // remove
        try {
            svm.removeStorageVolume(svName);
            Assertions.fail();
        } catch (IllegalStateException e) {
            Assertions.assertTrue(e.getMessage().contains("default storage volume can not be removed"));
        }

        ex = Assertions.assertThrows(MetaNotFoundException.class, () -> svm.removeStorageVolume(svName1));
        Assertions.assertEquals("Storage volume 'test1' does not exist", ex.getMessage());

        svm.createStorageVolume(svName1, "S3", locations, storageParams, Optional.of(false), "");
        svm.updateStorageVolume(svName1, null, null, storageParams, Optional.of(true), "test update");
        svm.setDefaultStorageVolume(svName1);

        sv = svm.getStorageVolumeByName(svName);
        svm.removeStorageVolume(svName);
        Assertions.assertFalse(svm.exists(svName));
    }

    @Test
    public void testImmutableProperties() throws DdlException, AlreadyExistsException {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = List.of("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        Assertions.assertTrue(svm.exists(svName));

        {
            Map<String, String> modifyParams = new HashMap<>();
            modifyParams.put(CloudConfigurationConstants.AWS_S3_ENABLE_PARTITIONED_PREFIX, "true");
            Assertions.assertThrows(DdlException.class, () ->
                    svm.updateStorageVolume(svName, null, null, modifyParams, Optional.of(false), ""));
        }

        {
            Map<String, String> modifyParams = new HashMap<>();
            modifyParams.put(CloudConfigurationConstants.AWS_S3_NUM_PARTITIONED_PREFIX, "12");
            Assertions.assertThrows(DdlException.class, () ->
                    svm.updateStorageVolume(svName, null, null, modifyParams, Optional.of(false), ""));
        }
    }

    @Test
    public void testBindAndUnbind() throws DdlException, AlreadyExistsException, MetaNotFoundException {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");

        Assertions.assertThrows(DdlException.class, () -> svm.bindDbToStorageVolume("0", 1L));
        Assertions.assertThrows(DdlException.class, () -> svm.bindTableToStorageVolume("0", 1L, 1L));
        // bind/unbind db and table to storage volume
        Assertions.assertTrue(svm.bindDbToStorageVolume(svName, 1L));
        Assertions.assertTrue(svm.bindTableToStorageVolume(svName, 1L, 1L));

        svm.updateStorageVolume(svName, null, null, storageParams, Optional.of(false), "test update");
        // disabled storage volume can not be bound.
        Throwable ex = Assertions.assertThrows(DdlException.class, () -> svm.bindDbToStorageVolume(svName, 1L));
        Assertions.assertEquals(String.format("Storage volume %s is disabled", svName), ex.getMessage());
        ex = Assertions.assertThrows(DdlException.class, () -> svm.bindTableToStorageVolume(svName, 1L, 1L));
        Assertions.assertEquals(String.format("Storage volume %s is disabled", svName), ex.getMessage());

        ex = Assertions.assertThrows(IllegalStateException.class, () -> svm.removeStorageVolume(svName));
        Assertions.assertEquals("Storage volume 'test' is referenced by dbs or tables, dbs: [1], tables: [1]", ex.getMessage());
        svm.unbindDbToStorageVolume(1L);
        svm.unbindTableToStorageVolume(1L);
        svm.removeStorageVolume(svName);
        Assertions.assertFalse(svm.exists(svName));
    }

    @Test
    public void testParseParamsFromConfig() {
        SharedDataStorageVolumeMgr sdsvm = new SharedDataStorageVolumeMgr();
        Map<String, String> params = Deencapsulation.invoke(sdsvm, "parseParamsFromConfig");
        Assertions.assertEquals("access_key", params.get(AWS_S3_ACCESS_KEY));
        Assertions.assertEquals("secret_key", params.get(AWS_S3_SECRET_KEY));
        Assertions.assertEquals("region", params.get(AWS_S3_REGION));
        Assertions.assertEquals("endpoint", params.get(AWS_S3_ENDPOINT));

        Config.cloud_native_storage_type = "aaa";
        params = Deencapsulation.invoke(sdsvm, "parseParamsFromConfig");
        Assertions.assertEquals(0, params.size());
    }

    @Test
    public void testParseLocationsFromConfig() throws InvalidConfException {
        Config.cloud_native_storage_type = "s3";
        Config.aws_s3_path = "default-bucket/1";
        {
            List<String> locations = SharedDataStorageVolumeMgr.parseLocationsFromConfig();
            Assertions.assertEquals(1, locations.size());
            Assertions.assertEquals("s3://default-bucket/1", locations.get(0));
        }

        // with s3:// prefix
        Config.aws_s3_path = "s3://default-bucket/1";
        {
            List<String> locations = SharedDataStorageVolumeMgr.parseLocationsFromConfig();
            Assertions.assertEquals(1, locations.size());
            Assertions.assertEquals("s3://default-bucket/1", locations.get(0));
        }

        Config.aws_s3_path = "s3://default-bucket";
        {
            List<String> locations = SharedDataStorageVolumeMgr.parseLocationsFromConfig();
            Assertions.assertEquals(1, locations.size());
            Assertions.assertEquals("s3://default-bucket", locations.get(0));
        }

        Config.aws_s3_path = "s3://default-bucket/";
        {
            List<String> locations = SharedDataStorageVolumeMgr.parseLocationsFromConfig();
            Assertions.assertEquals(1, locations.size());
            Assertions.assertEquals("s3://default-bucket/", locations.get(0));
        }

        // with invalid prefix
        Config.aws_s3_path = "://default-bucket/1";
        Assertions.assertThrows(InvalidConfException.class, SharedDataStorageVolumeMgr::parseLocationsFromConfig);
        // with wrong prefix
        Config.aws_s3_path = "hdfs://default-bucket/1";
        Assertions.assertThrows(InvalidConfException.class, SharedDataStorageVolumeMgr::parseLocationsFromConfig);

        Config.aws_s3_path = "s3://";
        Assertions.assertThrows(InvalidConfException.class, SharedDataStorageVolumeMgr::parseLocationsFromConfig);

        Config.aws_s3_path = "bucketname:30/b";
        Assertions.assertThrows(InvalidConfException.class, SharedDataStorageVolumeMgr::parseLocationsFromConfig);

        Config.aws_s3_path = "s3://bucketname:9030/b";
        Assertions.assertThrows(InvalidConfException.class, SharedDataStorageVolumeMgr::parseLocationsFromConfig);

        Config.aws_s3_path = "/";
        Assertions.assertThrows(InvalidConfException.class, SharedDataStorageVolumeMgr::parseLocationsFromConfig);

        Config.aws_s3_path = "";
        Assertions.assertThrows(InvalidConfException.class, SharedDataStorageVolumeMgr::parseLocationsFromConfig);

        Config.cloud_native_storage_type = "hdfs";
        Config.cloud_native_hdfs_url = "hdfs://url";
        {
            List<String> locations = SharedDataStorageVolumeMgr.parseLocationsFromConfig();
            Assertions.assertEquals(1, locations.size());
            Assertions.assertEquals("hdfs://url", locations.get(0));
        }
        Config.cloud_native_hdfs_url = "viewfs://host:9030/a/b/c";
        {
            List<String> locations = SharedDataStorageVolumeMgr.parseLocationsFromConfig();
            Assertions.assertEquals(1, locations.size());
            Assertions.assertEquals("viewfs://host:9030/a/b/c", locations.get(0));
        }
    }

    @Test
    public void testCreateBuiltinStorageVolume() throws DdlException, AlreadyExistsException, MetaNotFoundException {
        SharedDataStorageVolumeMgr sdsvm = new SharedDataStorageVolumeMgr();
        Assertions.assertFalse(sdsvm.exists(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME));

        Config.enable_load_volume_from_conf = false;
        sdsvm.createBuiltinStorageVolume();
        Assertions.assertFalse(sdsvm.exists(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME));

        Config.enable_load_volume_from_conf = true;
        String id = sdsvm.createBuiltinStorageVolume();
        String[] bucketAndPrefix = Deencapsulation.invoke(sdsvm, "getBucketAndPrefix");
        Assertions.assertEquals(bucketAndPrefix[0], id);
        Assertions.assertTrue(sdsvm.exists(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME));
        StorageVolume sv = sdsvm.getStorageVolumeByName(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        Assertions.assertEquals(id, sdsvm.getDefaultStorageVolumeId());

        FileStoreInfo fsInfo = sv.getCloudConfiguration().toFileStoreInfo();
        Assertions.assertEquals("region", fsInfo.getS3FsInfo().getRegion());
        Assertions.assertEquals("endpoint", fsInfo.getS3FsInfo().getEndpoint());
        Assertions.assertTrue(fsInfo.getS3FsInfo().hasCredential());
        Assertions.assertTrue(fsInfo.getS3FsInfo().getCredential().hasSimpleCredential());
        Assertions.assertFalse(fsInfo.getS3FsInfo().getPartitionedPrefixEnabled());
        Assertions.assertEquals(0, fsInfo.getS3FsInfo().getNumPartitionedPrefix());

        // Builtin storage volume has existed, the conf will be ignored
        Config.aws_s3_region = "region1";
        Config.aws_s3_endpoint = "endpoint1";
        sdsvm.createBuiltinStorageVolume();
        sv = sdsvm.getStorageVolumeByName(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        Assertions.assertTrue(sv.getCloudConfiguration().toFileStoreInfo().getS3FsInfo().hasCredential());
        Assertions.assertEquals("region", sv.getCloudConfiguration().toFileStoreInfo().getS3FsInfo().getRegion());
        Assertions.assertEquals("endpoint", sv.getCloudConfiguration().toFileStoreInfo().getS3FsInfo().getEndpoint());
        Assertions.assertTrue(sv.getCloudConfiguration().toFileStoreInfo().getS3FsInfo().hasCredential());
        Assertions.assertTrue(sv.getCloudConfiguration().toFileStoreInfo().getS3FsInfo().getCredential().hasSimpleCredential());

        String svName = "test";
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        sdsvm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        sdsvm.setDefaultStorageVolume(svName);

        Config.aws_s3_use_instance_profile = true;
        Config.aws_s3_use_aws_sdk_default_behavior = false;
        sdsvm.removeStorageVolume(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        sdsvm.createBuiltinStorageVolume();
        sv = sdsvm.getStorageVolumeByName(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        Assertions.assertTrue(sv.getCloudConfiguration().toFileStoreInfo().getS3FsInfo().hasCredential());
        Assertions.assertTrue(sv.getCloudConfiguration().toFileStoreInfo().getS3FsInfo().getCredential().hasProfileCredential());

        Config.aws_s3_iam_role_arn = "role_arn";
        Config.aws_s3_external_id = "external_id";
        sdsvm.removeStorageVolume(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        sdsvm.createBuiltinStorageVolume();
        sv = sdsvm.getStorageVolumeByName(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        Assertions.assertTrue(sv.getCloudConfiguration().toFileStoreInfo().getS3FsInfo().hasCredential());
        Assertions.assertTrue(
                sv.getCloudConfiguration().toFileStoreInfo().getS3FsInfo().getCredential().hasAssumeRoleCredential());

        Config.cloud_native_storage_type = "hdfs";
        Config.cloud_native_hdfs_url = "hdfs://url";
        sdsvm.removeStorageVolume(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        id = sdsvm.createBuiltinStorageVolume();
        Assertions.assertEquals(Config.cloud_native_hdfs_url, id);
        sv = sdsvm.getStorageVolumeByName(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        Assertions.assertTrue(sv.getCloudConfiguration().toFileStoreInfo().hasHdfsFsInfo());

        Config.cloud_native_storage_type = "azblob";
        Config.azure_blob_shared_key = "shared_key";
        Config.azure_blob_sas_token = "sas_token";
        Config.azure_blob_endpoint = "endpoint";
        Config.azure_blob_path = "path";
        sdsvm.removeStorageVolume(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        sdsvm.createBuiltinStorageVolume();
        sv = sdsvm.getStorageVolumeByName(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        Assertions.assertEquals("endpoint", sv.getCloudConfiguration().toFileStoreInfo().getAzblobFsInfo().getEndpoint());
        Assertions.assertEquals("shared_key",
                sv.getCloudConfiguration().toFileStoreInfo().getAzblobFsInfo().getCredential().getSharedKey());
        Assertions.assertEquals("sas_token",
                sv.getCloudConfiguration().toFileStoreInfo().getAzblobFsInfo().getCredential().getSasToken());

        Config.cloud_native_storage_type = "adls2";
        Config.azure_adls2_shared_key = "shared_key";
        Config.azure_adls2_sas_token = "sas_token";
        Config.azure_adls2_endpoint = "endpoint";
        Config.azure_adls2_path = "path";
        sdsvm.removeStorageVolume(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        sdsvm.createBuiltinStorageVolume();
        sv = sdsvm.getStorageVolumeByName(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        Assertions.assertEquals("endpoint", sv.getCloudConfiguration().toFileStoreInfo().getAdls2FsInfo().getEndpoint());
        Assertions.assertEquals("shared_key",
                sv.getCloudConfiguration().toFileStoreInfo().getAdls2FsInfo().getCredential().getSharedKey());
        Assertions.assertEquals("sas_token",
                sv.getCloudConfiguration().toFileStoreInfo().getAdls2FsInfo().getCredential().getSasToken());

        // Test ADLS2 OAuth2 with client endpoint (was broken by a typo: azure_adls2_oauth2_oauth2_client_endpoint)
        Config.azure_adls2_shared_key = "";
        Config.azure_adls2_sas_token = "";
        Config.azure_adls2_oauth2_use_managed_identity = false;
        Config.azure_adls2_oauth2_tenant_id = "tenant_id";
        Config.azure_adls2_oauth2_client_id = "client_id";
        Config.azure_adls2_oauth2_client_secret = "client_secret";
        Config.azure_adls2_oauth2_client_endpoint = "https://login.microsoftonline.com/tenant_id";
        sdsvm.removeStorageVolume(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        sdsvm.createBuiltinStorageVolume();
        sv = sdsvm.getStorageVolumeByName(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        Assertions.assertEquals("endpoint", sv.getCloudConfiguration().toFileStoreInfo().getAdls2FsInfo().getEndpoint());
        Assertions.assertEquals("tenant_id",
                sv.getCloudConfiguration().toFileStoreInfo().getAdls2FsInfo().getCredential().getTenantId());
        Assertions.assertEquals("client_id",
                sv.getCloudConfiguration().toFileStoreInfo().getAdls2FsInfo().getCredential().getClientId());
        Assertions.assertEquals("client_secret",
                sv.getCloudConfiguration().toFileStoreInfo().getAdls2FsInfo().getCredential().getClientSecret());
        Assertions.assertEquals("https://login.microsoftonline.com/tenant_id",
                sv.getCloudConfiguration().toFileStoreInfo().getAdls2FsInfo().getCredential().getAuthorityHost());

        Config.cloud_native_storage_type = "GS";
        Config.gcp_gcs_use_compute_engine_service_account = "true";
        Config.gcp_gcs_path = "gs://gs_path";
        sdsvm.removeStorageVolume(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        sdsvm.createBuiltinStorageVolume();
        sv = sdsvm.getStorageVolumeByName(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME);
        Assertions.assertEquals(true,
                sv.getCloudConfiguration().toFileStoreInfo().getGsFsInfo().getUseComputeEngineServiceAccount());
    }

    @Test
    public void testGetDefaultStorageVolume() throws IllegalAccessException, AlreadyExistsException,
            DdlException, NoSuchFieldException {
        SharedDataStorageVolumeMgr sdsvm = new SharedDataStorageVolumeMgr();
        sdsvm.createBuiltinStorageVolume();
        FieldUtils.writeField(sdsvm, "defaultStorageVolumeId", "", true);
        Assertions.assertEquals(SharedDataStorageVolumeMgr.BUILTIN_STORAGE_VOLUME, sdsvm.getDefaultStorageVolume().getName());

        String svName = "test";
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        sdsvm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        sdsvm.setDefaultStorageVolume(svName);
        Assertions.assertEquals(svName, sdsvm.getDefaultStorageVolume().getName());
    }

    @Test
    public void testGetStorageVolumeOfDb() throws DdlException, AlreadyExistsException {
        SharedDataStorageVolumeMgr sdsvm = new SharedDataStorageVolumeMgr();
        ErrorReportException ex = Assertions.assertThrows(ErrorReportException.class, () -> Deencapsulation.invoke(sdsvm,
                "getStorageVolumeOfDb", StorageVolumeMgr.DEFAULT));
        Assertions.assertEquals(ErrorCode.ERR_NO_DEFAULT_STORAGE_VOLUME, ex.getErrorCode());
        sdsvm.createBuiltinStorageVolume();
        String defaultSVId = sdsvm.getStorageVolumeByName(SharedDataStorageVolumeMgr.BUILTIN_STORAGE_VOLUME).getId();

        String svName = "test";
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        String testSVId = sdsvm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");

        StorageVolume sv = Deencapsulation.invoke(sdsvm, "getStorageVolumeOfDb", StorageVolumeMgr.DEFAULT);
        Assertions.assertEquals(defaultSVId, sv.getId());
        sv = Deencapsulation.invoke(sdsvm, "getStorageVolumeOfDb", svName);
        Assertions.assertEquals(testSVId, sv.getId());
    }

    @Test
    public void testGetStorageVolumeOfTable()
            throws DdlException, AlreadyExistsException {
        SharedDataStorageVolumeMgr sdsvm = new SharedDataStorageVolumeMgr();

        String svName = "test";
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        String testSVId = sdsvm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");

        new MockUp<SharedDataStorageVolumeMgr>() {
            @Mock
            public String getStorageVolumeIdOfDb(long dbId) {
                if (dbId == 1L) {
                    return testSVId;
                }
                return null;
            }
        };

        StorageVolume sv = Deencapsulation.invoke(sdsvm, "getStorageVolumeOfTable", "", 1L);
        Assertions.assertEquals(testSVId, sv.getId());
        Config.enable_load_volume_from_conf = false;
        ErrorReportException ex = Assertions.assertThrows(ErrorReportException.class, () -> Deencapsulation.invoke(sdsvm,
                "getStorageVolumeOfTable", "", 2L));
        Assertions.assertEquals(ErrorCode.ERR_NO_DEFAULT_STORAGE_VOLUME, ex.getErrorCode());
        Config.enable_load_volume_from_conf = true;
        ex = Assertions.assertThrows(ErrorReportException.class, () -> Deencapsulation.invoke(sdsvm,
                "getStorageVolumeOfTable", "", 2L));
        Assertions.assertEquals(ErrorCode.ERR_NO_DEFAULT_STORAGE_VOLUME, ex.getErrorCode());
        sdsvm.createBuiltinStorageVolume();
        String defaultSVId = sdsvm.getStorageVolumeByName(SharedDataStorageVolumeMgr.BUILTIN_STORAGE_VOLUME).getId();
        sv = Deencapsulation.invoke(sdsvm, "getStorageVolumeOfTable", StorageVolumeMgr.DEFAULT, 1L);
        Assertions.assertEquals(defaultSVId, sv.getId());
        sv = Deencapsulation.invoke(sdsvm, "getStorageVolumeOfTable", svName, 1L);
        Assertions.assertEquals(testSVId, sv.getId());
    }

    @Test
    public void testReplayBindDbToStorageVolume() throws DdlException, AlreadyExistsException {
        SharedDataStorageVolumeMgr sdsvm = new SharedDataStorageVolumeMgr();
        sdsvm.replayBindDbToStorageVolume(null, 2L);
        Assertions.assertTrue(sdsvm.dbToStorageVolume.isEmpty());
        Assertions.assertTrue(sdsvm.storageVolumeToDbs.isEmpty());

        String svName = "test";
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        String svId = sdsvm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");

        sdsvm.replayBindDbToStorageVolume(svId, 1L);
        Assertions.assertEquals(svId, sdsvm.getStorageVolumeIdOfDb(1L));
    }

    @Test
    public void testReplayBindTableToStorageVolume() throws DdlException, AlreadyExistsException {
        SharedDataStorageVolumeMgr sdsvm = new SharedDataStorageVolumeMgr();
        sdsvm.replayBindTableToStorageVolume(null, 2L);
        Assertions.assertTrue(sdsvm.tableToStorageVolume.isEmpty());
        Assertions.assertTrue(sdsvm.storageVolumeToTables.isEmpty());

        String svName = "test";
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        String svId = sdsvm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");

        sdsvm.replayBindTableToStorageVolume(svId, 1L);
        Assertions.assertEquals(svId, sdsvm.getStorageVolumeIdOfTable(1L));
    }

    @Test
    public void testGetBucketAndPrefix() throws Exception {
        String oldAwsS3Path = Config.aws_s3_path;

        SharedDataStorageVolumeMgr sdsvm = new SharedDataStorageVolumeMgr();
        Config.aws_s3_path = "bucket/dir1/dir2";
        String[] bucketAndPrefix1 = Deencapsulation.invoke(sdsvm, "getBucketAndPrefix");
        Assertions.assertEquals(2, bucketAndPrefix1.length);
        Assertions.assertEquals("bucket", bucketAndPrefix1[0]);
        Assertions.assertEquals("dir1/dir2", bucketAndPrefix1[1]);

        Config.aws_s3_path = "bucket";
        String[] bucketAndPrefix2 = Deencapsulation.invoke(sdsvm, "getBucketAndPrefix");
        Assertions.assertEquals(2, bucketAndPrefix2.length);
        Assertions.assertEquals("bucket", bucketAndPrefix2[0]);
        Assertions.assertEquals("", bucketAndPrefix2[1]);

        Config.aws_s3_path = "bucket/";
        String[] bucketAndPrefix3 = Deencapsulation.invoke(sdsvm, "getBucketAndPrefix");
        Assertions.assertEquals(2, bucketAndPrefix3.length);
        Assertions.assertEquals("bucket", bucketAndPrefix3[0]);
        Assertions.assertEquals("", bucketAndPrefix3[1]);

        // allow leading s3:// in configuration, will be just ignored.
        Config.aws_s3_path = "s3://a-bucket/b";
        {
            String[] bucketAndPrefix = Deencapsulation.invoke(sdsvm, "getBucketAndPrefix");
            Assertions.assertEquals(2, bucketAndPrefix.length);
            Assertions.assertEquals("a-bucket", bucketAndPrefix[0]);
            Assertions.assertEquals("b", bucketAndPrefix[1]);
        }

        Config.aws_s3_path = oldAwsS3Path;
    }

    @Test
    public void testGetAwsCredentialType() throws Exception {
        boolean oldAwsS3UseAwsSdkDefaultBehavior = Config.aws_s3_use_aws_sdk_default_behavior;
        boolean oldAwsS3UseInstanceProfile = Config.aws_s3_use_instance_profile;
        String oldAwsS3AccessKey = Config.aws_s3_access_key;
        String oldAwsS3SecretKey = Config.aws_s3_secret_key;
        String oldAwsS3IamRoleArn = Config.aws_s3_iam_role_arn;

        SharedDataStorageVolumeMgr sdsvm = new SharedDataStorageVolumeMgr();
        Config.aws_s3_use_aws_sdk_default_behavior = true;
        String credentialType1 = Deencapsulation.invoke(sdsvm, "getAwsCredentialType");
        Assertions.assertEquals("default", credentialType1);

        Config.aws_s3_use_aws_sdk_default_behavior = false;
        Config.aws_s3_use_instance_profile = true;
        Config.aws_s3_iam_role_arn = "";
        String credentialType2 = Deencapsulation.invoke(sdsvm, "getAwsCredentialType");
        Assertions.assertEquals("instance_profile", credentialType2);

        Config.aws_s3_use_aws_sdk_default_behavior = false;
        Config.aws_s3_use_instance_profile = true;
        Config.aws_s3_iam_role_arn = "abc";
        String credentialType3 = Deencapsulation.invoke(sdsvm, "getAwsCredentialType");
        Assertions.assertEquals("assume_role", credentialType3);

        Config.aws_s3_use_aws_sdk_default_behavior = false;
        Config.aws_s3_use_instance_profile = false;
        Config.aws_s3_access_key = "";
        String credentialType4 = Deencapsulation.invoke(sdsvm, "getAwsCredentialType");
        Assertions.assertNull(credentialType4);

        Config.aws_s3_use_aws_sdk_default_behavior = false;
        Config.aws_s3_use_instance_profile = false;
        Config.aws_s3_access_key = "abc";
        Config.aws_s3_secret_key = "abc";
        Config.aws_s3_iam_role_arn = "";
        String credentialType5 = Deencapsulation.invoke(sdsvm, "getAwsCredentialType");
        Assertions.assertEquals("simple", credentialType5);

        Config.aws_s3_use_aws_sdk_default_behavior = false;
        Config.aws_s3_use_instance_profile = false;
        Config.aws_s3_access_key = "abc";
        Config.aws_s3_secret_key = "abc";
        Config.aws_s3_iam_role_arn = "abc";
        String credentialType6 = Deencapsulation.invoke(sdsvm, "getAwsCredentialType");
        Assertions.assertNull(credentialType6);

        Config.aws_s3_use_aws_sdk_default_behavior = oldAwsS3UseAwsSdkDefaultBehavior;
        Config.aws_s3_use_instance_profile = oldAwsS3UseInstanceProfile;
        Config.aws_s3_access_key = oldAwsS3AccessKey;
        Config.aws_s3_secret_key = oldAwsS3SecretKey;
        Config.aws_s3_iam_role_arn = oldAwsS3IamRoleArn;
    }

    @Test
    public void testValidateStorageVolumeConfig() {
        SharedDataStorageVolumeMgr sdsvm = new SharedDataStorageVolumeMgr();

        Config.cloud_native_storage_type = "s3";
        Config.aws_s3_path = "";
        Assertions.assertThrows(InvalidConfException.class, sdsvm::validateStorageVolumeConfig);

        Config.aws_s3_path = "path";
        Config.aws_s3_region = "";
        Config.aws_s3_endpoint = "";
        Assertions.assertThrows(InvalidConfException.class, sdsvm::validateStorageVolumeConfig);

        Config.cloud_native_storage_type = "hdfs";
        Config.cloud_native_hdfs_url = "";
        Assertions.assertThrows(InvalidConfException.class, sdsvm::validateStorageVolumeConfig);

        Config.cloud_native_storage_type = "azblob";
        Config.azure_blob_path = "";
        Assertions.assertThrows(InvalidConfException.class, sdsvm::validateStorageVolumeConfig);

        Config.azure_blob_path = "blob";
        Config.azure_blob_endpoint = "";
        Assertions.assertThrows(InvalidConfException.class, sdsvm::validateStorageVolumeConfig);

        Config.cloud_native_storage_type = "adls2";
        Config.azure_adls2_path = "";
        Assertions.assertThrows(InvalidConfException.class, sdsvm::validateStorageVolumeConfig);

        Config.azure_adls2_path = "adls2";
        Config.azure_adls2_endpoint = "";
        Assertions.assertThrows(InvalidConfException.class, sdsvm::validateStorageVolumeConfig);
    }

    @Test
    public void testSerialization() throws IOException, SRMetaBlockException,
            SRMetaBlockEOFException, DdlException, AlreadyExistsException {
        String svName = "test";
        // create
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        String svId = svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        svm.setDefaultStorageVolume("test");
        svm.bindDbToStorageVolume(svName, 1L);
        svm.bindTableToStorageVolume(svName, 1L, 1L);
        Map<String, Set<Long>> storageVolumeToDbs = svm.storageVolumeToDbs;
        Map<String, Set<Long>> storageVolumeToTables = svm.storageVolumeToTables;
        Map<Long, String> dbToStorageVolume = svm.dbToStorageVolume;
        Map<Long, String> tableToStorageVolume = svm.tableToStorageVolume;

        // v4
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(out);
        ImageWriter imageWriter = new ImageWriter("", 0);
        imageWriter.setOutputStream(dos);
        svm.save(imageWriter);

        InputStream in = new ByteArrayInputStream(out.toByteArray());
        new DataInputStream(in);
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(new JsonReader(new InputStreamReader(in)));
        StorageVolumeMgr svm1 = new SharedDataStorageVolumeMgr();
        svm1.load(reader);
        Assertions.assertEquals(svId, svm1.getDefaultStorageVolumeId());
        Assertions.assertEquals(storageVolumeToDbs, svm1.storageVolumeToDbs);
        Assertions.assertEquals(storageVolumeToTables, svm1.storageVolumeToTables);
        Assertions.assertEquals(dbToStorageVolume, svm1.dbToStorageVolume);
        Assertions.assertEquals(tableToStorageVolume, svm1.tableToStorageVolume);
    }

    @Test
    public void testPostLoadImageRemovesStaleTableBindings() throws Exception {
        SharedDataStorageVolumeMgr source = new SharedDataStorageVolumeMgr();
        Map<String, String> params = Map.of(AWS_S3_REGION, "region", AWS_S3_ENDPOINT, "endpoint",
                AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        String staleVolumeId = source.createStorageVolume("stale", "S3", List.of("s3://abc"),
                params, Optional.empty(), "");
        String retainedVolumeId = source.createStorageVolume("retained", "S3", List.of("s3://abc"),
                params, Optional.empty(), "");

        GlobalStateMgr state = new GlobalStateMgr(new NodeMgr());
        LocalMetastore metastore = state.getLocalMetastore();
        CatalogRecycleBin recycleBin = state.getRecycleBin();
        Database db = new Database(100L, "live_db");
        metastore.unprotectCreateDb(db);
        LakeTable live = new LakeTable(101L, "tbl", List.of(), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new HashDistributionInfo());
        LakeTable temporary = new LakeTable(102L, "tbl", List.of(), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new HashDistributionInfo());
        temporary.setSessionId(UUID.randomUUID());
        db.registerTableUnlocked(live);
        db.registerTableUnlocked(temporary);
        LakeTable recycled = new LakeTable(103L, "recycled", List.of(), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new HashDistributionInfo());
        recycleBin.recycleTable(db.getId(), recycled, true);
        Database droppedDb = new Database(200L, "dropped_db");
        LakeTable recycledInDroppedDb = new LakeTable(201L, "recycled", List.of(), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new HashDistributionInfo());
        recycleBin.recycleTable(droppedDb.getId(), recycledInDroppedDb, true);
        recycleBin.recycleDatabase(droppedDb, Set.of(recycledInDroppedDb.getName()), true);
        LakeTable recycledWithoutDb = new LakeTable(202L, "orphaned", List.of(), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new HashDistributionInfo());
        recycleBin.recycleTable(300L, recycledWithoutDb, false);
        Set<Long> retainedIds = Set.of(live.getId(), temporary.getId(), recycled.getId(), recycledInDroppedDb.getId(),
                recycledWithoutDb.getId());
        for (Long tableId : retainedIds) {
            source.replayBindTableToStorageVolume(retainedVolumeId, tableId);
        }
        source.replayBindDbToStorageVolume(retainedVolumeId, db.getId());
        source.replayBindTableToStorageVolume(staleVolumeId, 301L);
        source.replayBindTableToStorageVolume(retainedVolumeId, 302L);

        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        source.save(image.getImageWriter());
        SharedDataStorageVolumeMgr loaded = new SharedDataStorageVolumeMgr();
        SRMetaBlockReader reader = image.getMetaBlockReader();
        loaded.load(reader);
        reader.close();
        Assertions.assertThrows(IllegalStateException.class, () -> loaded.removeStorageVolume("stale"));
        Deencapsulation.setField(state, "storageVolumeMgr", loaded);
        new MockUp<LakeTable>() {
            @Mock
            public void onReload() {
            }
        };

        state.postLoadImageWithRecoveryPolicy();

        Assertions.assertNull(loaded.getStorageVolumeIdOfTable(301L));
        Assertions.assertNull(loaded.getStorageVolumeIdOfTable(302L));
        Assertions.assertFalse(loaded.storageVolumeToTables.containsKey(staleVolumeId));
        Assertions.assertEquals(retainedIds, loaded.storageVolumeToTables.get(retainedVolumeId));
        for (Long tableId : retainedIds) {
            Assertions.assertEquals(retainedVolumeId, loaded.getStorageVolumeIdOfTable(tableId));
        }
        Assertions.assertEquals(Set.of(db.getId()), loaded.storageVolumeToDbs.get(retainedVolumeId));
        Assertions.assertEquals(retainedVolumeId, loaded.getStorageVolumeIdOfDb(db.getId()));
        loaded.removeStorageVolume("stale");
        Assertions.assertFalse(loaded.exists("stale"));
        Assertions.assertThrows(IllegalStateException.class, () -> loaded.removeStorageVolume("retained"));

        // The next checkpoint retains the cleaned maps, and repeating post-load cleanup is harmless.
        UtFrameUtils.PseudoImage checkpoint = new UtFrameUtils.PseudoImage();
        loaded.save(checkpoint.getImageWriter());
        SharedDataStorageVolumeMgr checkpointLoaded = new SharedDataStorageVolumeMgr();
        SRMetaBlockReader checkpointReader = checkpoint.getMetaBlockReader();
        checkpointLoaded.load(checkpointReader);
        checkpointReader.close();
        checkpointLoaded.removeStaleTableBindings(metastore, recycleBin.getAllTableIds());
        Assertions.assertEquals(loaded.storageVolumeToTables, checkpointLoaded.storageVolumeToTables);
        Assertions.assertEquals(loaded.tableToStorageVolume, checkpointLoaded.tableToStorageVolume);
    }

    @Test
    public void testCleanupLogsAffectedStorageVolumeIds() {
        SharedDataStorageVolumeMgr manager = new SharedDataStorageVolumeMgr();
        manager.replayBindTableToStorageVolume("stale-volume-a", 90101L);
        manager.replayBindTableToStorageVolume("stale-volume-a", 90102L);
        manager.replayBindTableToStorageVolume("stale-volume-b", 90103L);
        manager.replayBindTableToStorageVolume("retained-volume", 90104L);
        LocalMetastore metastore = new GlobalStateMgr(new NodeMgr()).getLocalMetastore();

        List<String> messages = new CopyOnWriteArrayList<>();
        AbstractAppender appender = new AbstractAppender("storage-volume-cleanup-log-capture", null, null) {
            @Override
            public void append(LogEvent event) {
                messages.add(event.getMessage().getFormattedMessage());
            }
        };
        Logger logger = (Logger) LogManager.getLogger(StorageVolumeMgr.class);
        Level oldLevel = logger.getLevel();
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.INFO);
        try {
            manager.removeStaleTableBindings(metastore, Set.of(90104L));
            manager.removeStaleTableBindings(metastore, Set.of(90104L));
        } finally {
            logger.setLevel(oldLevel);
            logger.removeAppender(appender);
            appender.stop();
        }

        Assertions.assertEquals(1, messages.size());
        String message = messages.get(0);
        Assertions.assertTrue(message.startsWith("Removed 3 stale table bindings from storage volumes "));
        Assertions.assertTrue(message.contains("stale-volume-a"));
        Assertions.assertTrue(message.contains("stale-volume-b"));
        Assertions.assertFalse(message.contains("retained-volume"));
    }

    @Test
    public void testGetTableBindingsOfBuiltinStorageVolume() throws DdlException, AlreadyExistsException {
        new MockUp<LocalMetastore>() {
            @Mock
            public List<Long> getDbIdsIncludeRecycleBin() {
                return Arrays.asList(10001L);
            }

            @Mock
            public Database getDbIncludeRecycleBin(long dbId) {
                return new Database(dbId, "");
            }

            @Mock
            public List<Table> getTablesIncludeRecycleBin(Database db) {
                long dbId = 10001L;
                long tableId = 10002L;
                long partitionId = 10003L;
                long indexId = 10004L;
                long tablet1Id = 10010L;
                long tablet2Id = 10011L;

                // Schema
                List<Column> columns = Lists.newArrayList();
                Column k1 = new Column("k1", IntegerType.INT, true, null, "", "");
                columns.add(k1);
                columns.add(new Column("k2", IntegerType.BIGINT, true, null, "", ""));
                columns.add(new Column("v", IntegerType.BIGINT, false, AggregateType.SUM, "0", ""));

                // Tablet
                Tablet tablet1 = new LakeTablet(tablet1Id);
                Tablet tablet2 = new LakeTablet(tablet2Id);

                // Index
                MaterializedIndex index = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL);
                TabletMeta tabletMeta = new TabletMeta(dbId, tableId, partitionId, indexId, TStorageMedium.HDD, true);
                index.addTablet(tablet1, tabletMeta);
                index.addTablet(tablet2, tabletMeta);

                // Partition
                DistributionInfo distributionInfo = new HashDistributionInfo(10, Lists.newArrayList(k1));
                PartitionInfo partitionInfo = new SinglePartitionInfo();
                partitionInfo.setReplicationNum(partitionId, (short) 3);

                // Lake table
                LakeTable table = new LakeTable(tableId, "t1", columns, KeysType.AGG_KEYS, partitionInfo, distributionInfo);
                return Arrays.asList(table);
            }
        };

        SharedDataStorageVolumeMgr sdsvm = new SharedDataStorageVolumeMgr();
        Assertions.assertEquals(Arrays.asList(Arrays.asList(10001L), Arrays.asList(10002L)),
                sdsvm.getBindingsOfBuiltinStorageVolume());

        sdsvm.createBuiltinStorageVolume();
        sdsvm.bindDbToStorageVolume(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME, 10001L);
        Assertions.assertEquals(Arrays.asList(new ArrayList(), new ArrayList()), sdsvm.getBindingsOfBuiltinStorageVolume());

        sdsvm.unbindDbToStorageVolume(10001L);
        sdsvm.bindTableToStorageVolume(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME, 10001L, 10002L);
        Assertions.assertEquals(Arrays.asList(Arrays.asList(10001L), new ArrayList()), sdsvm.getBindingsOfBuiltinStorageVolume());
    }

    @Test
    public void testGetStorageVolumeNameOfTable() throws DdlException, AlreadyExistsException {
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        svm.createBuiltinStorageVolume();
        svm.bindTableToStorageVolume(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME, 1L, 1L);
        Assertions.assertEquals(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME, svm.getStorageVolumeNameOfTable(1L));
        Assertions.assertEquals(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME, svm.getStorageVolumeNameOfTable(2L));
    }

    @Test
    public void testGetStorageVolumeNameOfDb() throws DdlException, AlreadyExistsException {
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        svm.createBuiltinStorageVolume();
        svm.bindDbToStorageVolume(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME, 1L);
        Assertions.assertEquals(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME, svm.getStorageVolumeNameOfDb(1L));
        Assertions.assertEquals(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME, svm.getStorageVolumeNameOfDb(2L));
    }

    @Test
    public void testCreateHDFS() throws DdlException, AlreadyExistsException, MetaNotFoundException {
        String svName = "test";
        // create
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("hdfs://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put("dfs.nameservices", "ha_cluster");
        storageParams.put("dfs.ha.namenodes.ha_cluster", "ha_n1,ha_n2");
        storageParams.put("dfs.namenode.rpc-address.ha_cluster.ha_n1", "<hdfs_host>:<hdfs_port>");
        storageParams.put("dfs.namenode.rpc-address.ha_cluster.ha_n2", "<hdfs_host>:<hdfs_port>");
        svm.createStorageVolume(svName, "hdfs", locations, storageParams, Optional.empty(), "");
        Assertions.assertEquals(true, svm.exists(svName));

        storageParams.put("dfs.client.failover.proxy.provider",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");
        svm.updateStorageVolume(svName, null, null, storageParams, Optional.of(false), "");
        Assertions.assertEquals(false, svm.getStorageVolumeByName(svName).getEnabled());
    }

    @Test
    public void testCreateStorageVolumeWithInvalidParams() throws DdlException {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = new ArrayList<>(Arrays.asList("{hdfs://abc}"));
        Map<String, String> storageParams = new HashMap<>();
        Assertions.assertThrows(DdlException.class,
                () -> svm.createStorageVolume(svName, "hdfs", locations, storageParams, Optional.empty(), ""));

        locations.clear();
        locations.add("ablob://abc");
        Assertions.assertThrows(DdlException.class,
                () -> svm.createStorageVolume(svName, "s3", locations, storageParams, Optional.empty(), ""));

        locations.clear();
        locations.add("s3://abc");
        Assertions.assertThrows(DdlException.class,
                () -> svm.createStorageVolume(svName, "azblob", locations, storageParams, Optional.empty(), ""));

        Assertions.assertThrows(DdlException.class,
                () -> svm.createStorageVolume(svName, "abc", locations, storageParams, Optional.empty(), ""));

        {
            // only for s3
            Map<String, String> params = new HashMap<>();
            params.put(CloudConfigurationConstants.AWS_S3_NUM_PARTITIONED_PREFIX, "32");
            Assertions.assertThrows(DdlException.class,
                    () -> svm.createStorageVolume(svName, "azblob", locations, params, Optional.empty(), ""));
        }
        {
            // only for s3
            Map<String, String> params = new HashMap<>();
            params.put(CloudConfigurationConstants.AWS_S3_ENABLE_PARTITIONED_PREFIX, "true");
            Assertions.assertThrows(DdlException.class,
                    () -> svm.createStorageVolume(svName, "azblob", locations, params, Optional.empty(), ""));
        }
        {
            // should be a number
            Map<String, String> params = new HashMap<>();
            params.put(CloudConfigurationConstants.AWS_S3_NUM_PARTITIONED_PREFIX, "not_a_number");
            Assertions.assertThrows(DdlException.class,
                    () -> svm.createStorageVolume(svName, "s3", locations, params, Optional.empty(), ""));
        }
        {
            // should be a positive integer
            Map<String, String> params = new HashMap<>();
            params.put(CloudConfigurationConstants.AWS_S3_NUM_PARTITIONED_PREFIX, "-1");
            Assertions.assertThrows(DdlException.class,
                    () -> svm.createStorageVolume(svName, "s3", locations, params, Optional.empty(), ""));
        }
    }

    @Test
    public void testCreateStorageVolumeAccessCheckFailureInSharedDataMode() {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");

        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };

        new MockUp<StorageVolumeAccessChecker>() {
            @Mock
            public void check(String name, String svType, List<String> checkedLocations, Map<String, String> params)
                    throws DdlException {
                throw new DdlException("mock access check error");
            }
        };

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), ""));
        Assertions.assertEquals("mock access check error", ex.getMessage());
    }

    @Test
    public void testCreateStorageVolumeSkipsAccessCheckWhenAlreadyExists()
            throws DdlException, AlreadyExistsException {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");

        AtomicInteger checkCallCount = new AtomicInteger(0);

        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };

        new MockUp<StorageVolumeAccessChecker>() {
            @Mock
            public void check(String name, String svType, List<String> checkedLocations, Map<String, String> params) {
                checkCallCount.incrementAndGet();
            }
        };

        // First create succeeds and invokes the access check exactly once.
        svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        Assertions.assertEquals(1, checkCallCount.get());

        // Re-creating the same name must throw AlreadyExistsException without invoking the
        // access check again — this preserves `CREATE STORAGE VOLUME IF NOT EXISTS` semantics
        // (DDLStmtExecutor suppresses AlreadyExistsException, but would propagate a DdlException).
        Assertions.assertThrows(AlreadyExistsException.class,
                () -> svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), ""));
        Assertions.assertEquals(1, checkCallCount.get());
    }

    @Test
    public void testUpdateStorageVolumeAccessCheckFailureInSharedDataMode() throws DdlException, AlreadyExistsException {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");

        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };

        new MockUp<StorageVolumeAccessChecker>() {
            @Mock
            public void check(String name, String svType, List<String> checkedLocations, Map<String, String> params)
                    throws DdlException {
                if ("test".equals(name) && "region1".equals(params.get(AWS_S3_REGION))) {
                    throw new DdlException("mock access check error on update");
                }
            }
        };

        svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        Map<String, String> updateParams = new HashMap<>();
        updateParams.put(AWS_S3_REGION, "region1");
        updateParams.put(AWS_S3_ENDPOINT, "endpoint");
        updateParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");

        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> svm.updateStorageVolume(svName, null, null, updateParams, Optional.of(true), ""));
        Assertions.assertEquals("mock access check error on update", ex.getMessage());
        Assertions.assertEquals("region",
                svm.getStorageVolumeByName(svName).getProperties().get(AWS_S3_REGION));
    }

    @Test
    public void testStorageVolumeAccessCheckSkippedInSharedNothingMode() throws DdlException, AlreadyExistsException {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        AtomicInteger callCount = new AtomicInteger(0);

        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return false;
            }
        };

        new MockUp<StorageVolumeAccessChecker>() {
            @Mock
            public void check(String name, String svType, List<String> checkedLocations, Map<String, String> params) {
                callCount.incrementAndGet();
            }
        };

        svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        Assertions.assertEquals(0, callCount.get());
    }

    @Test
    public void testStorageVolumeAccessCheckSkippedWhenConfigDisabled() throws DdlException, AlreadyExistsException {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        AtomicInteger callCount = new AtomicInteger(0);
        Config.enable_storage_volume_access_check = false;

        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };

        new MockUp<StorageVolumeAccessChecker>() {
            @Mock
            public void check(String name, String svType, List<String> checkedLocations, Map<String, String> params) {
                callCount.incrementAndGet();
            }
        };

        svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        Assertions.assertEquals(0, callCount.get());
    }

    @Test
    public void testUpdateMetadataOnlySkipsAccessCheck() throws DdlException, AlreadyExistsException,
            MetaNotFoundException {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");

        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };

        new MockUp<StorageVolumeAccessChecker>() {
            @Mock
            public void check(String name, String svType, List<String> checkedLocations, Map<String, String> params)
                    throws DdlException {
                throw new DdlException("access check should not be called for metadata-only update");
            }
        };

        // Create with access check mocked to fail - need to bypass for creation
        new MockUp<StorageVolumeAccessChecker>() {
            @Mock
            public void check(String name, String svType, List<String> checkedLocations, Map<String, String> params) {
                // allow creation
            }
        };
        svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");

        // Now mock access check to throw - metadata-only updates should NOT trigger it
        new MockUp<StorageVolumeAccessChecker>() {
            @Mock
            public void check(String name, String svType, List<String> checkedLocations, Map<String, String> params)
                    throws DdlException {
                throw new DdlException("access check should not be called for metadata-only update");
            }
        };

        // Update only comment - should succeed without access check
        svm.updateStorageVolume(svName, null, null, new HashMap<>(), Optional.empty(), "new comment");
        Assertions.assertEquals("new comment", svm.getStorageVolumeByName(svName).getComment());

        // Update only enabled - should succeed without access check
        svm.updateStorageVolume(svName, null, null, new HashMap<>(), Optional.of(true), "");

        // Update with params - should trigger access check and fail
        Map<String, String> updateParams = new HashMap<>();
        updateParams.put(AWS_S3_REGION, "region2");
        updateParams.put(AWS_S3_ENDPOINT, "endpoint");
        updateParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> svm.updateStorageVolume(svName, null, null, updateParams, Optional.empty(), ""));
        Assertions.assertEquals("access check should not be called for metadata-only update", ex.getMessage());
    }

    @Test
    public void testUpdateLocationsRejected() throws DdlException, AlreadyExistsException, MetaNotFoundException {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");

        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };

        new MockUp<StorageVolumeAccessChecker>() {
            @Mock
            public void check(String name, String svType, List<String> checkedLocations, Map<String, String> params) {
            }
        };

        svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");

        // ALTER with locations should be rejected — locations are immutable after creation
        List<String> newLocations = Arrays.asList("s3://abc", "s3://def");
        DdlException ex = Assertions.assertThrows(DdlException.class,
                () -> svm.updateStorageVolume(svName, null, newLocations, new HashMap<>(), Optional.empty(), ""));
        Assertions.assertTrue(ex.getMessage().contains("locations cannot be changed after creation"));

        // Empty (but non-null) locations list must also be rejected to prevent clearing LOCATIONS.
        DdlException emptyEx = Assertions.assertThrows(DdlException.class,
                () -> svm.updateStorageVolume(svName, null, new ArrayList<>(), new HashMap<>(), Optional.empty(), ""));
        Assertions.assertTrue(emptyEx.getMessage().contains("locations cannot be changed after creation"));
    }

    @Test
    public void testUpdateStorageVolumeAccessCheckPassInSharedDataMode()
            throws DdlException, AlreadyExistsException, MetaNotFoundException {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");

        AtomicInteger callCount = new AtomicInteger(0);

        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };

        new MockUp<StorageVolumeAccessChecker>() {
            @Mock
            public void check(String name, String svType, List<String> checkedLocations, Map<String, String> params) {
                callCount.incrementAndGet();
            }
        };

        // Create succeeds with mocked access check (1 call).
        svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        Assertions.assertEquals(1, callCount.get());

        // Update with new connectivity-affecting params and the access check passing exercises the
        // full Step 2 (candidate copy + access check) and Step 3 (re-locked write + persist) paths.
        Map<String, String> updateParams = new HashMap<>();
        updateParams.put(AWS_S3_REGION, "region2");
        updateParams.put(AWS_S3_ENDPOINT, "endpoint2");
        updateParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        svm.updateStorageVolume(svName, null, null, updateParams, Optional.of(true), "updated");
        Assertions.assertEquals(2, callCount.get());

        StorageVolume sv = svm.getStorageVolumeByName(svName);
        Assertions.assertEquals("region2", sv.getProperties().get(AWS_S3_REGION));
        Assertions.assertEquals("endpoint2", sv.getProperties().get(AWS_S3_ENDPOINT));
        Assertions.assertEquals("updated", sv.getComment());
        Assertions.assertTrue(sv.getEnabled());
    }

    @Test
    public void testUpdateStorageVolumeDisableNonDefaultInSharedDataMode()
            throws DdlException, AlreadyExistsException, MetaNotFoundException {
        String svName = "test";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");

        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };

        new MockUp<StorageVolumeAccessChecker>() {
            @Mock
            public void check(String name, String svType, List<String> checkedLocations, Map<String, String> params) {
            }
        };

        svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");

        // Disabling a non-default volume exercises the !enabledValue Precondition path in
        // applyChangesToVolume without rejecting the request.
        svm.updateStorageVolume(svName, null, null, new HashMap<>(), Optional.of(false), "");
        Assertions.assertFalse(svm.getStorageVolumeByName(svName).getEnabled());
    }

    @Test
    public void testApplyChangesToVolumeAllBranches() throws Exception {
        String svName = "test";
        SharedDataStorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        String svId = svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");

        StorageVolume original = svm.getStorageVolumeByName(svName);

        // applyChangesToVolume is a private helper. Some of its branches (svType, locations) are
        // unreachable through the public ALTER path because the early-return guards reject those
        // mutations. Drive every branch directly so the helper is fully covered for line coverage.
        java.lang.reflect.Method apply = StorageVolumeMgr.class.getDeclaredMethod(
                "applyChangesToVolume", StorageVolume.class, String.class, String.class,
                List.class, String.class, Map.class, Optional.class);
        apply.setAccessible(true);

        // Branch coverage: enabled present + svType + locations + comment + params all set.
        {
            StorageVolume target = new StorageVolume(original);
            Map<String, String> newParams = new HashMap<>();
            newParams.put(AWS_S3_REGION, "region-new");
            newParams.put(AWS_S3_ENDPOINT, "endpoint-new");
            newParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
            List<String> newLocations = Arrays.asList("s3://abc", "s3://def");
            apply.invoke(svm, target, svId, "S3", newLocations, "new comment", newParams, Optional.of(true));
            Assertions.assertEquals("S3", target.getType());
            Assertions.assertEquals(newLocations, target.getLocations());
            Assertions.assertEquals("new comment", target.getComment());
            Assertions.assertTrue(target.getEnabled());
            Assertions.assertEquals("region-new", target.getProperties().get(AWS_S3_REGION));
        }

        // Branch coverage: every Optional / Strings.isNullOrEmpty guard taking the SKIP path.
        {
            StorageVolume target = new StorageVolume(original);
            String previousComment = target.getComment();
            Boolean previousEnabled = target.getEnabled();
            apply.invoke(svm, target, svId, null, null, null, new HashMap<String, String>(), Optional.empty());
            Assertions.assertEquals(previousComment, target.getComment());
            Assertions.assertEquals(previousEnabled, target.getEnabled());
        }

        // Branch coverage: enabled present + false on a non-default volume — the inner !enabledValue
        // Preconditions check passes because currentId differs from defaultStorageVolumeId.
        {
            StorageVolume target = new StorageVolume(original);
            apply.invoke(svm, target, svId, null, null, null, new HashMap<String, String>(), Optional.of(false));
            Assertions.assertFalse(target.getEnabled());
        }
    }

    @Test
    public void testApplyChangesToVolumeRejectsDisablingDefault() throws Exception {
        String svName = "test";
        SharedDataStorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        String svId = svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        svm.setDefaultStorageVolume(svName);

        StorageVolume target = new StorageVolume(svm.getStorageVolumeByName(svName));

        java.lang.reflect.Method apply = StorageVolumeMgr.class.getDeclaredMethod(
                "applyChangesToVolume", StorageVolume.class, String.class, String.class,
                List.class, String.class, Map.class, Optional.class);
        apply.setAccessible(true);

        // Disabling the default volume must trip the Preconditions guard inside applyChangesToVolume.
        java.lang.reflect.InvocationTargetException ex = Assertions.assertThrows(
                java.lang.reflect.InvocationTargetException.class,
                () -> apply.invoke(svm, target, svId, null, null, null, new HashMap<String, String>(),
                        Optional.of(false)));
        Assertions.assertTrue(ex.getCause() instanceof IllegalStateException);
        Assertions.assertEquals("Default volume can not be disabled", ex.getCause().getMessage());
    }

    @Test
    public void testUpgrade() throws IOException, SRMetaBlockException, SRMetaBlockEOFException,
            DdlException, AlreadyExistsException {
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        svm.createBuiltinStorageVolume();
        Set<Long> dbs = new HashSet<>();
        dbs.add(1L);
        svm.storageVolumeToDbs.put(null, dbs);
        Set<Long> tables = new HashSet<>();
        tables.add(2L);
        svm.storageVolumeToTables.put(null, tables);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(out);
        ImageWriter imageWriter = new ImageWriter("", 0);
        imageWriter.setOutputStream(dos);
        svm.save(imageWriter);

        InputStream in = new ByteArrayInputStream(out.toByteArray());
        SRMetaBlockReader reader = new SRMetaBlockReaderV2(new JsonReader(new InputStreamReader(in)));
        StorageVolumeMgr svm1 = new SharedDataStorageVolumeMgr();
        svm1.load(reader);
        Assertions.assertEquals(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME, svm1.getDefaultStorageVolume().getName());
        Assertions.assertTrue(svm1.storageVolumeToDbs.isEmpty());
        Assertions.assertTrue(svm1.storageVolumeToTables.isEmpty());
        Assertions.assertTrue(svm1.dbToStorageVolume.isEmpty());
        Assertions.assertTrue(svm1.tableToStorageVolume.isEmpty());
        Assertions.assertEquals(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME, svm1.getStorageVolumeNameOfDb(1L));
        Assertions.assertEquals(StorageVolumeMgr.BUILTIN_STORAGE_VOLUME, svm1.getStorageVolumeNameOfTable(1L));
    }

    @Test
    public void testDropSnapshotStorageVolume(@Mocked GlobalStateMgr globalStateMgr)
            throws AlreadyExistsException, DdlException, MetaNotFoundException {
        ClusterSnapshotMgr clusterSnapshotMgr = new ClusterSnapshotMgr();
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;

                globalStateMgr.getCurrentState().getClusterSnapshotMgr();
                result = clusterSnapshotMgr;

                globalStateMgr.getCurrentState().getClusterSnapshotMgr().getAutomatedSnapshotSvName();
                result = "test_snap";
            }
        };

        String svName = "test_snap";
        // create
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put("aaa", "bbb");
        storageParams.put(AWS_S3_REGION, "region");
        Assertions.assertThrows(DdlException.class,
                () -> svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), ""));
        storageParams.remove("aaa");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        String svKey = svm.createStorageVolume(svName, "S3", locations, storageParams, Optional.empty(), "");
        Assertions.assertEquals(true, svm.exists(svName));
        Assertions.assertEquals(svName, svm.getStorageVolumeName(svKey));
        // remove
        DdlException ex = Assertions.assertThrows(DdlException.class, () -> svm.removeStorageVolume(svName));
        Assertions.assertEquals("Snapshot enabled on storage volume 'test_snap', drop volume failed.", ex.getMessage());
    }

    @Test
    public void testRestoreStorageVolumeToVTabletGroupMappings() {
        new MockUp<GlobalStateMgr>() {

            @Mock
            public StarOSAgent getStarOSAgent() {
                return starOSAgent;
            }
        };


        // Test normal
        new MockUp<StarOSAgent>() {
            private long id = 1;
            final long existedShardId = 10001L;
            final long existedGroupId = 20001L;

            @Mock
            public List<FileStoreInfo> listFileStore() throws DdlException {
                Map<String, String> properties = new HashMap<>();
                properties.put(StorageVolume.V_SHARD_ID, String.valueOf(existedShardId));
                properties.put(StorageVolume.V_SHARD_GROUP_ID, String.valueOf(existedGroupId));
                FileStoreInfo fsInfo1 = FileStoreInfo.newBuilder().setFsKey(String.valueOf(id++))
                        .putAllProperties(properties).build();

                FileStoreInfo fsInfo2 = FileStoreInfo.newBuilder().setFsKey(String.valueOf(id++)).build();

                properties = new HashMap<>();
                properties.put(StorageVolume.V_SHARD_ID, String.valueOf(existedShardId));
                properties.put(StorageVolume.V_SHARD_GROUP_ID, "not valid format number");
                FileStoreInfo fsInfo3 = FileStoreInfo.newBuilder().setFsKey(String.valueOf(id++))
                        .putAllProperties(properties).build();
                return List.of(fsInfo1, fsInfo2, fsInfo3);
            }
        };

        SharedDataStorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        svm.restoreStorageVolumeToVTabletGroupMappings();

        Assert.assertTrue(svm.hasStorageVolumeBindAsVirtualGroup(20001L));

        // corner case: listFileStore failed with DDL exception
        // storage mapping should keep unmodified
        new MockUp<StarOSAgent>() {

            @Mock
            public List<FileStoreInfo> listFileStore() throws DdlException {
                throw new DdlException("Mocked exception");
            }
        };

        svm.restoreStorageVolumeToVTabletGroupMappings();
        Assert.assertTrue(svm.hasStorageVolumeBindAsVirtualGroup(20001L));
    }

    @Test
    public void testGetOrCreateVirtualTabletIdStorageVolumeNotExist() {
        String storageVolumeName = "test_sv";
        String srcServiceId = "test_service_id";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();

        ExceptionChecker.expectThrowsWithMsg(MetaNotFoundException.class,
                "Unknown src storage volume while creating virtual tablet: " + storageVolumeName,
                () -> svm.getOrCreateVirtualTabletId(storageVolumeName, srcServiceId));
    }

    @Test
    public void testGetOrCreateVirtualTabletIdNormal()
            throws DdlException, AlreadyExistsException, StarClientException, MetaNotFoundException {

        long expectedVirtualTabletId = 20001;
        new MockUp<GlobalStateMgr>() {

            @Mock
            public StarOSAgent getStarOSAgent() {
                return starOSAgent;
            }

            @Mock
            public long getNextId() {
                return expectedVirtualTabletId;
            }
        };

        String storageVolumeName = "test_sv";
        String srcServiceId = "test_service_id";
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();

        // create
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");
        String svKey = svm.createStorageVolume(storageVolumeName, "S3", locations, storageParams, Optional.empty(), "");
        Assertions.assertTrue(svm.exists(storageVolumeName));
        Assertions.assertEquals(storageVolumeName, svm.getStorageVolumeName(svKey));

        long groupId = 1001L;
        FilePathInfo pathInfo = FilePathInfo.newBuilder().build();
        new Expectations() {
            {
                starOSAgent.allocateFilePath(anyString, srcServiceId);
                result = pathInfo;

                starOSAgent.createShardGroupForVirtualTablet();
                result = groupId;

                starOSAgent.createShardWithVirtualTabletId(pathInfo, (FileCacheInfo) any, groupId, (HashMap) any,
                        expectedVirtualTabletId, WarehouseManager.DEFAULT_RESOURCE);
                result = null;
            }
        };

        ExceptionChecker.expectThrowsNoException(() -> {
            Assertions.assertEquals(expectedVirtualTabletId, svm.getOrCreateVirtualTabletId(storageVolumeName, srcServiceId));
        });

        svm.removeStorageVolume(storageVolumeName);
    }

    @Test
    public void testGetOrCreateVirtualTabletIdWhileStorageVolumeAlreadyHasVirtualTabletId()
            throws DdlException, AlreadyExistsException, MetaNotFoundException {

        new MockUp<GlobalStateMgr>() {
            @Mock
            public StarOSAgent getStarOSAgent() {
                return starOSAgent;
            }
        };

        new MockUp<StarOSAgent>() {
            Map<String, FileStoreInfo> fileStores = new HashMap<>();
            private long id = 1;
            final long existedShardId = 10001L;
            final long existedGroupId = 20001L;

            @Mock
            public String addFileStore(FileStoreInfo fsInfo) {
                if (fsInfo.getFsKey().isEmpty()) {
                    Map<String, String> properties = new HashMap<>();
                    properties.put(StorageVolume.V_SHARD_ID, String.valueOf(existedShardId));
                    properties.put(StorageVolume.V_SHARD_GROUP_ID, String.valueOf(existedGroupId));
                    fsInfo = fsInfo.toBuilder().setFsKey(String.valueOf(id++)).putAllProperties(properties).build();
                }
                fileStores.put(fsInfo.getFsKey(), fsInfo);
                return fsInfo.getFsKey();
            }

            @Mock
            public FileStoreInfo getFileStoreByName(String fsName) {
                for (FileStoreInfo fsInfo : fileStores.values()) {
                    if (fsInfo.getFsName().equals(fsName)) {
                        return fsInfo;
                    }
                }
                return null;
            }

            @Mock
            public FileStoreInfo getFileStore(String fsKey) {
                return fileStores.get(fsKey);
            }
        };

        String storageVolumeName = "test_sv";
        String srcServiceId = "test_service_id";

        // create
        List<String> locations = Arrays.asList("s3://abc");
        Map<String, String> storageParams = new HashMap<>();
        storageParams.put(AWS_S3_REGION, "region");
        storageParams.put(AWS_S3_ENDPOINT, "endpoint");
        storageParams.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "true");

        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        String svKey = svm.createStorageVolume(storageVolumeName, "S3", locations, storageParams, Optional.empty(), "");
        Assertions.assertTrue(svm.exists(storageVolumeName));
        Assertions.assertEquals(storageVolumeName, svm.getStorageVolumeName(svKey));

        long existedShardId = 10001L;
        long existedGroupId = 20001L;
        StorageVolume storageVolume = svm.getStorageVolumeByName(storageVolumeName);
        storageVolume.setVTabletId(existedShardId);
        storageVolume.setVTabletGroupId(existedGroupId);

        ExceptionChecker.expectThrowsNoException(() -> {
            Assertions.assertEquals(existedShardId, svm.getOrCreateVirtualTabletId(storageVolumeName, srcServiceId));
        });

        long notExistedGroupId = 30001L;
        svm.updateStorageVolumeVTabletMapping(storageVolumeName, existedShardId, existedGroupId);
        Assertions.assertTrue(svm.hasStorageVolumeBindAsVirtualGroup(existedGroupId));
        Assertions.assertFalse(svm.hasStorageVolumeBindAsVirtualGroup(notExistedGroupId));

        svm.removeStorageVolume(storageVolumeName);
    }

    // ------------------------------------------------------------------
    // ALTER STORAGE VOLUME credential switching.
    //
    // ALTER merges properties into the existing set (StorageVolume.setCloudConfiguration),
    // and AwsCloudCredential.toFileStoreInfo() picks the first match in the order
    //   sdk_default > instance_profile > web_identity > access_key/secret_key
    // persisting only that one credential case. The tests below pin that behavior so a
    // change to either the merge or the ordering is caught here.
    // ------------------------------------------------------------------

    private static Map<String, String> baseParams() {
        Map<String, String> params = new HashMap<>();
        params.put(AWS_S3_REGION, "region");
        params.put(AWS_S3_ENDPOINT, "endpoint");
        params.put(AWS_S3_USE_AWS_SDK_DEFAULT_BEHAVIOR, "false");
        params.put(AWS_S3_USE_INSTANCE_PROFILE, "false");
        return params;
    }

    private static Map<String, String> webIdentityParams(String iamRoleArn, String externalId) {
        Map<String, String> params = baseParams();
        params.put(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE, "true");
        if (iamRoleArn != null) {
            params.put(AWS_S3_IAM_ROLE_ARN, iamRoleArn);
            params.put(AWS_S3_EXTERNAL_ID, externalId);
        }
        return params;
    }

    private static Map<String, String> instanceProfileParams() {
        Map<String, String> params = baseParams();
        params.put(AWS_S3_USE_INSTANCE_PROFILE, "true");
        return params;
    }

    private static Map<String, String> accessKeyParams() {
        Map<String, String> params = baseParams();
        params.put(AWS_S3_ACCESS_KEY, "ak");
        params.put(AWS_S3_SECRET_KEY, "sk");
        return params;
    }

    private static StorageVolumeMgr createVolume(String svName, Map<String, String> params)
            throws AlreadyExistsException, DdlException {
        StorageVolumeMgr svm = new SharedDataStorageVolumeMgr();
        svm.createStorageVolume(svName, "S3", Arrays.asList("s3://abc"), params, Optional.empty(), "");
        return svm;
    }

    /**
     * Reads the volume back through StarOS, so the returned map is re-synthesized from the
     * persisted credential case rather than echoed from the FE-side param map.
     */
    private static Map<String, String> reloadParams(StorageVolumeMgr svm, String svName) {
        return svm.getStorageVolumeByName(svName).getProperties();
    }

    private static void alter(StorageVolumeMgr svm, String svName, Map<String, String> params)
            throws DdlException, MetaNotFoundException {
        svm.updateStorageVolume(svName, null, null, params, Optional.empty(), "");
    }

    @Test
    public void testAlterWebIdentityUpdatesRoleArnAndExternalId()
            throws AlreadyExistsException, DdlException, MetaNotFoundException {
        String svName = "sv_wi_update";
        StorageVolumeMgr svm = createVolume(svName, webIdentityParams("arn:aws:iam::111:role/old", "old-ext"));

        Map<String, String> update = new HashMap<>();
        update.put(AWS_S3_IAM_ROLE_ARN, "arn:aws:iam::222:role/new");
        update.put(AWS_S3_EXTERNAL_ID, "new-ext");
        alter(svm, svName, update);

        Map<String, String> params = reloadParams(svm, svName);
        Assertions.assertEquals("true", params.get(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE));
        Assertions.assertEquals("arn:aws:iam::222:role/new", params.get(AWS_S3_IAM_ROLE_ARN));
        Assertions.assertEquals("new-ext", params.get(AWS_S3_EXTERNAL_ID));
    }

    @Test
    public void testAlterWebIdentityClearsRoleArnAndExternalId()
            throws AlreadyExistsException, DdlException, MetaNotFoundException {
        String svName = "sv_wi_clear";
        StorageVolumeMgr svm = createVolume(svName, webIdentityParams("arn:aws:iam::111:role/old", "old-ext"));

        Map<String, String> update = new HashMap<>();
        update.put(AWS_S3_IAM_ROLE_ARN, "");
        update.put(AWS_S3_EXTERNAL_ID, "");
        alter(svm, svName, update);

        Map<String, String> params = reloadParams(svm, svName);
        Assertions.assertEquals("true", params.get(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE));
        Assertions.assertEquals("", params.get(AWS_S3_IAM_ROLE_ARN));
        Assertions.assertEquals("", params.get(AWS_S3_EXTERNAL_ID));
    }

    /**
     * Setting only the lower-precedence method's properties succeeds but does not switch the
     * credential, and the supplied properties are not persisted at all.
     */
    @Test
    public void testAlterDoesNotSwitchFromWebIdentityToAccessKeyWithoutDisablingIt()
            throws AlreadyExistsException, DdlException, MetaNotFoundException {
        String svName = "sv_wi_to_ak";
        StorageVolumeMgr svm = createVolume(svName, webIdentityParams(null, null));

        Map<String, String> update = new HashMap<>();
        update.put(AWS_S3_ACCESS_KEY, "ak");
        update.put(AWS_S3_SECRET_KEY, "sk");
        alter(svm, svName, update);

        Map<String, String> params = reloadParams(svm, svName);
        Assertions.assertEquals("true", params.get(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE));
        Assertions.assertFalse(params.containsKey(AWS_S3_ACCESS_KEY));
        Assertions.assertFalse(params.containsKey(AWS_S3_SECRET_KEY));
    }

    @Test
    public void testAlterDoesNotSwitchFromInstanceProfileToWebIdentityWithoutDisablingIt()
            throws AlreadyExistsException, DdlException, MetaNotFoundException {
        String svName = "sv_ip_to_wi";
        StorageVolumeMgr svm = createVolume(svName, instanceProfileParams());

        Map<String, String> update = new HashMap<>();
        update.put(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE, "true");
        alter(svm, svName, update);

        Map<String, String> params = reloadParams(svm, svName);
        Assertions.assertEquals("true", params.get(AWS_S3_USE_INSTANCE_PROFILE));
        // The readback synthesizes "false" from the instance-profile branch, overwriting the
        // value that was just set.
        Assertions.assertEquals("false", params.get(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE));
    }

    @Test
    public void testAlterSwitchesFromWebIdentityToAccessKeyWhenDisabled()
            throws AlreadyExistsException, DdlException, MetaNotFoundException {
        String svName = "sv_wi_to_ak_ok";
        StorageVolumeMgr svm = createVolume(svName, webIdentityParams(null, null));

        Map<String, String> update = new HashMap<>();
        update.put(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE, "false");
        update.put(AWS_S3_ACCESS_KEY, "ak");
        update.put(AWS_S3_SECRET_KEY, "sk");
        alter(svm, svName, update);

        Map<String, String> params = reloadParams(svm, svName);
        Assertions.assertEquals("false", params.get(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE));
        Assertions.assertEquals("ak", params.get(AWS_S3_ACCESS_KEY));
        Assertions.assertEquals("sk", params.get(AWS_S3_SECRET_KEY));
    }

    @Test
    public void testAlterSwitchesFromInstanceProfileToWebIdentityWhenDisabled()
            throws AlreadyExistsException, DdlException, MetaNotFoundException {
        String svName = "sv_ip_to_wi_ok";
        StorageVolumeMgr svm = createVolume(svName, instanceProfileParams());

        Map<String, String> update = new HashMap<>();
        update.put(AWS_S3_USE_INSTANCE_PROFILE, "false");
        update.put(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE, "true");
        update.put(AWS_S3_IAM_ROLE_ARN, "arn:aws:iam::333:role/hop");
        alter(svm, svName, update);

        Map<String, String> params = reloadParams(svm, svName);
        Assertions.assertEquals("false", params.get(AWS_S3_USE_INSTANCE_PROFILE));
        Assertions.assertEquals("true", params.get(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE));
        Assertions.assertEquals("arn:aws:iam::333:role/hop", params.get(AWS_S3_IAM_ROLE_ARN));
    }

    /**
     * Web Identity outranks Access Key and Secret Key, so enabling it is enough to switch.
     */
    @Test
    public void testAlterSwitchesFromAccessKeyToWebIdentityWithSingleProperty()
            throws AlreadyExistsException, DdlException, MetaNotFoundException {
        String svName = "sv_ak_to_wi";
        StorageVolumeMgr svm = createVolume(svName, accessKeyParams());

        Map<String, String> update = new HashMap<>();
        update.put(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE, "true");
        alter(svm, svName, update);

        Map<String, String> params = reloadParams(svm, svName);
        Assertions.assertEquals("true", params.get(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE));
        Assertions.assertFalse(params.containsKey(AWS_S3_ACCESS_KEY));
    }

    /**
     * iam_role_arn is not a use_* property, so it survives the merge and is applied to the
     * method the volume switches to.
     */
    @Test
    public void testAlterCarriesRoleArnOverToTheNewMethod()
            throws AlreadyExistsException, DdlException, MetaNotFoundException {
        String svName = "sv_wi_role_residue";
        StorageVolumeMgr svm = createVolume(svName, webIdentityParams("arn:aws:iam::444:role/leftover", "leftover-ext"));

        Map<String, String> update = new HashMap<>();
        update.put(AWS_S3_USE_INSTANCE_PROFILE, "true");
        update.put(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE, "false");
        alter(svm, svName, update);

        Map<String, String> params = reloadParams(svm, svName);
        Assertions.assertEquals("true", params.get(AWS_S3_USE_INSTANCE_PROFILE));
        Assertions.assertEquals("false", params.get(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE));
        // The leftover role became the role that Instance Profile assumes.
        Assertions.assertEquals("arn:aws:iam::444:role/leftover", params.get(AWS_S3_IAM_ROLE_ARN));
        Assertions.assertEquals("leftover-ext", params.get(AWS_S3_EXTERNAL_ID));
    }

    @Test
    public void testAlterClearingRoleArnAvoidsCarryOver()
            throws AlreadyExistsException, DdlException, MetaNotFoundException {
        String svName = "sv_wi_role_cleared";
        StorageVolumeMgr svm = createVolume(svName, webIdentityParams("arn:aws:iam::444:role/leftover", "leftover-ext"));

        Map<String, String> update = new HashMap<>();
        update.put(AWS_S3_USE_INSTANCE_PROFILE, "true");
        update.put(AWS_S3_USE_WEB_IDENTITY_TOKEN_FILE, "false");
        update.put(AWS_S3_IAM_ROLE_ARN, "");
        update.put(AWS_S3_EXTERNAL_ID, "");
        alter(svm, svName, update);

        Map<String, String> params = reloadParams(svm, svName);
        Assertions.assertEquals("true", params.get(AWS_S3_USE_INSTANCE_PROFILE));
        // Instance profile without a role is stored as a profile credential, which carries no
        // role fields at all.
        Assertions.assertFalse(params.containsKey(AWS_S3_IAM_ROLE_ARN));
    }
}
