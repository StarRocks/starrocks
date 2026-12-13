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

import com.starrocks.catalog.UserIdentity;
import com.starrocks.qe.ConnectContext;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResourceImpl;

import java.util.Date;
import java.util.Set;

public class RangerStarRocksAccessRequest extends RangerAccessRequestImpl {
    /** The cluster name of a request when the Ranger plugin has none configured. */
    public static final String DEFAULT_CLUSTER_NAME = "starrocks";

    private static final Logger LOG = LogManager.getLogger(RangerStarRocksAccessRequest.class);

    private RangerStarRocksAccessRequest() {
    }

    public static RangerStarRocksAccessRequest createAccessRequest(RangerAccessResourceImpl resource,
                                                                   UserIdentity user,
                                                                   Set<String> groups,
                                                                   String accessType,
                                                                   String clusterName,
                                                                   ConnectContext session) {
        RangerStarRocksAccessRequest request = new RangerStarRocksAccessRequest();
        request.setUser(user.getUser());
        request.setUserGroups(groups);
        request.setAccessType(accessType);
        request.setResource(resource);
        request.setClientIPAddress(user.getHost());
        request.setClientType("starrocks");
        request.setClusterName(resolveClusterName(clusterName, session));
        request.setAccessTime(new Date());

        LOG.debug("RangerStarRocksAccessRequest | " + request);

        return request;
    }

    /**
     * The cluster name that Ranger audit shows and that policy conditions such as {@code accessed-from-cluster} match.
     * In order: the session variable {@code ranger_access_cluster_name} of the session being checked, the cluster
     * name configured for the plugin with {@code ranger.plugin.<service type>.access.cluster.name}, and
     * {@value #DEFAULT_CLUSTER_NAME}.
     * <p>
     * The session is the one the check was handed, not the thread-local one, which is null or another session's on
     * a thread that does not run the statement. The thread-local session is used only when none is passed.
     */
    static String resolveClusterName(String configuredClusterName, ConnectContext session) {
        ConnectContext context = session != null ? session : ConnectContext.get();
        if (context != null && context.getSessionVariable() != null) {
            String fromSession = context.getSessionVariable().getRangerAccessClusterName();
            if (StringUtils.isNotEmpty(fromSession)) {
                return fromSession;
            }
        }
        return StringUtils.isBlank(configuredClusterName) ? DEFAULT_CLUSTER_NAME : configuredClusterName;
    }
}
