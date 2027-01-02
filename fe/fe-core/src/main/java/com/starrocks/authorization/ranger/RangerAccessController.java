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
package com.starrocks.authorization.ranger;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.ExternalAccessController;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.authorization.RejectedRecordsRowAccessPolicy;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.parser.SqlParser;
import org.apache.commons.lang.StringUtils;
import org.apache.ranger.audit.provider.AuditProviderFactory;
import org.apache.ranger.authorization.hadoop.config.RangerPluginConfig;
import org.apache.ranger.plugin.audit.RangerDefaultAuditHandler;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.policyengine.RangerAccessResourceImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResult;
import org.apache.ranger.plugin.policyengine.RangerAccessResultProcessor;
import org.apache.ranger.plugin.policyengine.RangerPolicyEngine;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;

import static com.starrocks.server.GlobalStateMgr.isCheckpointThread;
import static java.util.Locale.ENGLISH;

public abstract class RangerAccessController extends ExternalAccessController implements AccessTypeConverter {
    private static final Logger LOG = LoggerFactory.getLogger(RangerAccessController.class);
    private static volatile boolean auditInitFailed = false;
    protected final RangerBasePlugin rangerPlugin;

    // Row filters and masks come from Ranger, per user and resource: any table may have one.
    @Override
    public boolean mayHavePolicy(ConnectContext context, TableName tableName) {
        return true;
    }

    public RangerAccessController(String serviceType, String serviceName) {
        RangerPluginConfig rangerPluginContext = buildRangerPluginContext(serviceType, serviceName);
        rangerPlugin = new RangerBasePlugin(rangerPluginContext);
        if (!isCheckpointThread()) {
            // Audit first, so a broken audit config disables only audit; init() then skips it.
            initAuditIfNeeded(rangerPlugin);
            rangerPlugin.init(); // this will initialize policy engine and policy refresher
        }
        rangerPlugin.setResultProcessor(new RangerDefaultAuditHandler());

        LOG.info("Start Ranger plugin ({} - {}) success",
                rangerPluginContext.getServiceType(), rangerPluginContext.getServiceName());
    }

    /**
     * Initializes Ranger's process-wide audit factory so that a broken audit configuration
     * disables only audit.
     * <p>
     * {@link RangerBasePlugin#init()} initializes the audit factory before building the policy
     * engine, and the factory marks itself initialized before it creates any destination. A
     * destination class that is not on the classpath (Solr on a build without
     * ranger-audit-dest-solr, or log4j, hdfs and kafka, which are not shipped since Ranger 2.8)
     * therefore failed the first catalog access after every FE start, and later accesses
     * silently dropped every audit event. Retrying is pointless: the classpath and the audit
     * file only change with a restart.
     */
    private static synchronized void initAuditIfNeeded(RangerBasePlugin plugin) {
        AuditProviderFactory factory = AuditProviderFactory.getInstance();
        Properties properties = plugin.getConfig().getProperties();
        if (factory.isInitDone() || properties == null) {
            return;
        }
        try {
            factory.init(useJettyFreeSolrAudit(properties), plugin.getAppId());
        } catch (Exception | LinkageError e) {
            auditInitFailed = true;
            LOG.error("Failed to initialize Ranger audit for service type {}. Authorization keeps working, but this FE "
                    + "writes no Ranger audit event until it is restarted with a fixed audit configuration. Check the "
                    + "enabled xasecure.audit.* destinations in ranger-{}-audit.xml: this FE ships only the 'file' and "
                    + "'solr' Ranger audit destinations.", plugin.getServiceType(), plugin.getServiceType(), e);
        }
    }

    /**
     * Makes an enabled {@code xasecure.audit.destination.solr} use
     * {@link JettyFreeSolrAuditDestination}, because Ranger's own class needs Jetty, which the
     * FE does not ship. A {@code xasecure.audit.destination.solr.classname} the user set is
     * kept. Returns a copy when it changes anything; {@code props} is not modified.
     */
    @VisibleForTesting
    static Properties useJettyFreeSolrAudit(Properties props) {
        for (String name : props.stringPropertyNames()) {
            // Ranger compares the destination name and the "enabled" value without case.
            if (!name.equalsIgnoreCase("xasecure.audit.destination.solr")
                    || !List.of("true", "enable", "enabled").contains(props.getProperty(name).toLowerCase(ENGLISH))) {
                continue;
            }
            String classNameKey = name + ".classname";
            if (StringUtils.isNotEmpty(props.getProperty(classNameKey))) {
                return props;
            }
            Properties ret = new Properties();
            ret.putAll(props);
            ret.setProperty(classNameKey, JettyFreeSolrAuditDestination.class.getName());
            LOG.info("Using {} for Ranger audit destination {}", JettyFreeSolrAuditDestination.class.getName(), name);
            return ret;
        }
        return props;
    }

    public static boolean isAuditInitFailed() {
        return auditInitFailed;
    }

    protected RangerPluginConfig buildRangerPluginContext(String serviceType, String serviceName) {
        LOG.info("Interacting with Ranger Admin Server using SIMPLE authentication");
        return new RangerPluginConfig(serviceType, serviceName, serviceType,
                null, null, null);
    }

    public RangerBasePlugin getRangerPlugin() {
        return rangerPlugin;
    }

    /** The resource of {@code tableName} in this controller's Ranger service. */
    protected abstract RangerAccessResourceImpl tableResource(TableName tableName);

    /** The resource of column {@code column} of {@code tableName} in this controller's Ranger service. */
    protected abstract RangerAccessResourceImpl columnResource(TableName tableName, String column);

    @Override
    public Map<String, Expr> getColumnMaskingPolicy(ConnectContext context, TableName tableName, List<Column> columns) {
        return columnMaskingPolicy(context, tableName, columns, true);
    }

    @Override
    public Map<String, Expr> getColumnMaskingPolicyWithoutAudit(ConnectContext context, TableName tableName,
                                                                List<Column> columns) {
        return columnMaskingPolicy(context, tableName, columns, false);
    }

    @Override
    public Expr getRowAccessPolicy(ConnectContext context, TableName tableName) {
        return rowAccessPolicy(context, tableName, true);
    }

    @Override
    public Expr getRowAccessPolicyWithoutAudit(ConnectContext context, TableName tableName) {
        return rowAccessPolicy(context, tableName, false);
    }

    private Map<String, Expr> columnMaskingPolicy(ConnectContext context, TableName tableName, List<Column> columns,
                                                  boolean audit) {
        Map<String, Expr> maskingExprMap = Maps.newHashMap();
        for (Column column : columns) {
            RangerAccessResourceImpl resource = columnResource(tableName, column.getName());
            Expr maskingExpr = audit
                    ? getColumnMaskingExpression(resource, column, context)
                    : getColumnMaskingExpressionWithoutAudit(resource, column, context);
            if (maskingExpr != null) {
                maskingExprMap.put(column.getName(), maskingExpr);
            }
        }
        return maskingExprMap;
    }

    private Expr rowAccessPolicy(ConnectContext context, TableName tableName, boolean audit) {
        // The built-in row access policy on _statistics_.rejected_records applies whether the cluster runs
        // Ranger or the native authorizer, so it takes precedence over any Ranger-defined policy for that one
        // table; every other table goes through Ranger.
        if (RejectedRecordsRowAccessPolicy.matches(tableName)) {
            return RejectedRecordsRowAccessPolicy.buildPolicy(context, tableName);
        }
        RangerAccessResourceImpl resource = tableResource(tableName);
        return audit
                ? getRowAccessExpression(resource, context)
                : getRowAccessExpressionWithoutAudit(resource, context);
    }

    /**
     * The plugin's result processor is its audit handler: a policy evaluation that gets it records the policy hit as
     * an audit event, with the same handler {@link #hasPermission} uses through {@code isAccessAllowed}; one that
     * gets null is not audited. A masking or row filter hit is an audit event of its own in Ranger (Hive's and
     * Trino's plugins record it), so the lookups that apply a policy audit, and only a lookup that merely inspects
     * one takes the {@code WithoutAudit} variant.
     */
    public Expr getColumnMaskingExpression(RangerAccessResourceImpl resource, Column column, ConnectContext context) {
        return evalColumnMasking(resource, column, context, rangerPlugin.getResultProcessor());
    }

    protected Expr getColumnMaskingExpressionWithoutAudit(RangerAccessResourceImpl resource, Column column,
                                                          ConnectContext context) {
        return evalColumnMasking(resource, column, context, null);
    }

    private Expr evalColumnMasking(RangerAccessResourceImpl resource, Column column, ConnectContext context,
                                   RangerAccessResultProcessor auditHandler) {
        RangerStarRocksAccessRequest request = RangerStarRocksAccessRequest.createAccessRequest(
                resource, context.getCurrentUserIdentity(), context.getGroups(),
                PrivilegeType.SELECT.name().toLowerCase(ENGLISH), rangerPlugin.getClusterName());

        RangerAccessResult result = rangerPlugin.evalDataMaskPolicies(request, auditHandler);
        if (result != null && result.isMaskEnabled()) {
            String maskType = result.getMaskType();
            RangerServiceDef.RangerDataMaskTypeDef maskTypeDef = result.getMaskTypeDef();
            String transformer = null;

            if (maskTypeDef != null) {
                transformer = maskTypeDef.getTransformer();
            }

            if (StringUtils.equalsIgnoreCase(maskType, RangerPolicy.MASK_TYPE_NULL)) {
                transformer = "NULL";
            } else if (StringUtils.equalsIgnoreCase(maskType, RangerPolicy.MASK_TYPE_CUSTOM)) {
                String maskedValue = result.getMaskedValue();
                transformer = Objects.requireNonNullElse(maskedValue, "NULL");
            }

            if (StringUtils.isNotEmpty(transformer)) {
                transformer = transformer.replace("{col}", column.getName())
                        .replace("{type}", column.getType().toSql());
            }

            return SqlParser.parseSqlToExpr(transformer, context.getSessionVariable().getSqlMode());
        }

        return null;
    }

    /** See {@link #getColumnMaskingExpression}. */
    protected Expr getRowAccessExpression(RangerAccessResourceImpl resource, ConnectContext context) {
        return evalRowAccess(resource, context, rangerPlugin.getResultProcessor());
    }

    protected Expr getRowAccessExpressionWithoutAudit(RangerAccessResourceImpl resource, ConnectContext context) {
        return evalRowAccess(resource, context, null);
    }

    private Expr evalRowAccess(RangerAccessResourceImpl resource, ConnectContext context,
                               RangerAccessResultProcessor auditHandler) {
        RangerStarRocksAccessRequest request = RangerStarRocksAccessRequest.createAccessRequest(
                resource, context.getCurrentUserIdentity(), context.getGroups(),
                PrivilegeType.SELECT.name().toLowerCase(ENGLISH), rangerPlugin.getClusterName());
        RangerAccessResult result = rangerPlugin.evalRowFilterPolicies(request, auditHandler);
        if (result != null && result.isRowFilterEnabled()) {
            return SqlParser.parseSqlToExpr(result.getFilterExpr(), context.getSessionVariable().getSqlMode());
        } else {
            return null;
        }
    }

    protected void hasPermission(RangerAccessResourceImpl resource, UserIdentity user, Set<String> groups,
                                 PrivilegeType privilegeType)
            throws AccessDeniedException {
        // root user bypasses Ranger authorization entirely
        if (UserIdentity.ROOT.equals(user)) {
            return;
        }
        String accessType;
        if (privilegeType.equals(PrivilegeType.ANY)) {
            accessType = RangerPolicyEngine.ANY_ACCESS;
        } else {
            accessType = convertToAccessType(privilegeType);
        }

        RangerStarRocksAccessRequest request =
                RangerStarRocksAccessRequest.createAccessRequest(resource, user, groups, accessType,
                        rangerPlugin.getClusterName());
        RangerAccessResult result = rangerPlugin.isAccessAllowed(request);
        if (result == null || !result.getIsAllowed()) {
            throw new AccessDeniedException();
        }
    }
}
