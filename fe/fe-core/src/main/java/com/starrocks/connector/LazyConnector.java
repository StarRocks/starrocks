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

package com.starrocks.connector;

import com.starrocks.authorization.AccessController;
import com.starrocks.authorization.AccessControllerFactory;
import com.starrocks.authorization.AllowAllAccessController;
import com.starrocks.authorization.NativeAccessController;
import com.starrocks.authorization.ranger.hive.RangerHiveAccessController;
import com.starrocks.authorization.ranger.hive.RangerHiveCatalogProperties;
import com.starrocks.authorization.ranger.starrocks.RangerStarRocksAccessController;
import com.starrocks.common.Config;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.extension.ExtensionManager;
import com.starrocks.sql.analyzer.Authorizer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Map;
import java.util.Objects;

public class LazyConnector implements Connector {
    private static final Logger LOG = LogManager.getLogger(LazyConnector.class);
    private Connector delegate;
    private final ConnectorContext context;

    public LazyConnector(ConnectorContext context) {
        this.context = context;
    }

    @Override
    public ConnectorMetadata getMetadata() {
        initIfNeeded();
        return delegate.getMetadata();
    }

    public void initIfNeeded() {
        synchronized (this) {
            if (delegate == null) {
                Connector connector = null;
                try {
                    // Connector first: if it rejects the properties, ALTER CATALOG fails with the old controller intact.
                    connector = ConnectorFactory.createRealConnector(context);
                    installAccessControl();
                    delegate = connector;
                } catch (Exception e) {
                    if (connector != null) {
                        try {
                            connector.shutdown();
                        } catch (Exception shutdownFailure) {
                            e.addSuppressed(shutdownFailure);
                        }
                    }
                    LOG.error("Failed to init connector [type: {}, name: {}]",
                            context.getType(), context.getCatalogName(), e);
                    throw new StarRocksConnectorException("Failed to init connector [type: %s, name: %s]. msg: %s",
                            context.getType(), context.getCatalogName(), e.getMessage());
                }
            }
        }
    }

    // Registers this catalog's access controller from its current properties, replacing any older one.
    private void installAccessControl() {
        String serviceName = context.getProperties().get(RangerHiveCatalogProperties.SERVICE_NAME);
        String accessControl =
                context.getProperties().getOrDefault("catalog.access.control", Config.access_control);
        if (serviceName == null || serviceName.isEmpty()) {
            if (accessControl.equals("ranger")) {
                Authorizer.getInstance()
                        .setAccessControl(context.getCatalogName(), new RangerStarRocksAccessController());
            } else if (accessControl.equals("allowall")) {
                Authorizer.getInstance()
                        .setAccessControl(context.getCatalogName(), new AllowAllAccessController());
            } else if (accessControl.equals("extension")) {
                if (!ExtensionManager.hasComponent(AccessControllerFactory.class)) {
                    throw new StarRocksConnectorException(
                            "No AccessControllerFactory is registered for catalog %s. "
                                    + "Load a static FE extension that registers one.",
                            context.getCatalogName());
                }
                AccessControllerFactory factory =
                        ExtensionManager.getComponent(AccessControllerFactory.class);
                AccessController controller = Objects.requireNonNull(
                        factory.createAccessController(context),
                        "AccessControllerFactory returned null");
                Authorizer.getInstance().setAccessControl(context.getCatalogName(), controller);
            } else {
                Authorizer.getInstance()
                        .setAccessControl(context.getCatalogName(), new NativeAccessController());
            }
        } else {
            Boolean catalogPrefixEnabled =
                    RangerHiveCatalogProperties.parseCatalogPrefixEnabled(context.getProperties());
            Authorizer.getInstance().setAccessControl(context.getCatalogName(),
                    new RangerHiveAccessController(serviceName, catalogPrefixEnabled));
        }
    }

    /**
     * On a follower, an ALTER CATALOG is replayed without initializing the new connector, so the
     * controller registered by the previous connector would keep authorizing with the old properties
     * until something touches this catalog's metadata. Statements such as USE or SHOW CREATE DATABASE
     * authorize before any metadata access, so refresh the controller right away when one is
     * already registered; a catalog that was never initialized here stays lazy.
     */
    public void refreshAccessControlIfRegistered() {
        if (Authorizer.getInstance().catalogToAccessControl.containsKey(context.getCatalogName())) {
            installAccessControl();
        }
    }

    @Override
    public void shutdown() {
        synchronized (this) {
            if (delegate != null) {
                delegate.shutdown();
            }
        }
    }

    @Override
    public boolean supportMemoryTrack() {
        initIfNeeded();
        return delegate.supportMemoryTrack();
    }

    @Override
    public Map<String, Long> estimateCount() {
        initIfNeeded();
        return delegate.estimateCount();
    }

    @Override
    public long estimateSize() {
        initIfNeeded();
        return delegate.estimateSize();
    }

    public String getRealConnectorClassName() {
        if (delegate != null) {
            return delegate.getClass().getSimpleName();
        } else {
            return LazyConnector.class.getSimpleName();
        }
    }
}
