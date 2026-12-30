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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/common/proc/FrontendsProcNode.java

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

package com.starrocks.common.proc;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.util.NetUtils;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.Frontend;
import org.apache.commons.validator.routines.InetAddressValidator;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;

/*
 * Show current added frontends
 * SHOW PROC /frontends/
 */
public class FrontendsProcNode implements ProcNodeInterface {
    private static final Logger LOG = LogManager.getLogger(FrontendsProcNode.class);

    public static final ImmutableList<String> TITLE_NAMES = new ImmutableList.Builder<String>()
            .add("Id").add("Name").add("IP").add("EditLogPort").add("HttpPort").add("QueryPort").add("RpcPort")
            .add("Role").add("ClusterId").add("Join").add("Alive").add("ReplayedJournalId")
            .add("LastHeartbeat").add("IsHelper").add("ErrMsg").add("StartTime").add("Version")
            .add("HeapMemoryRatio")
            .build();

    private GlobalStateMgr globalStateMgr;

    public FrontendsProcNode(GlobalStateMgr globalStateMgr) {
        this.globalStateMgr = globalStateMgr;
    }

    @Override
    public ProcResult fetchResult() {
        BaseProcResult result = new BaseProcResult();
        result.setNames(TITLE_NAMES);

        List<List<String>> infos = Lists.newArrayList();

        getFrontendsInfo(globalStateMgr, infos);

        for (List<String> info : infos) {
            result.addRow(info);
        }

        return result;
    }

    public static void getFrontendsInfo(GlobalStateMgr globalStateMgr, List<List<String>> infos) {
        InetSocketAddress leader = null;
        try {
            leader = globalStateMgr.getHaProtocol().getLeader();
        } catch (Exception e) {
            // this may happen when majority of FOLLOWERS are down and no MASTER right now.
            LOG.warn("failed to get leader: {}", e.getMessage());
        }

        // get all node which are joined in bdb group
        List<InetSocketAddress> allFe = globalStateMgr.getHaProtocol().getElectableNodes(true /* include leader */);
        allFe.addAll(globalStateMgr.getHaProtocol().getObserverNodes());
        List<Pair<String, Integer>> helperNodes = globalStateMgr.getNodeMgr().getHelperNodes();

        for (Frontend fe : globalStateMgr.getNodeMgr().getFrontends(null /* all */)) {
            List<String> info = new ArrayList<String>();
            info.add(Integer.toString(fe.getFid()));
            info.add(fe.getNodeName());
            info.add(fe.getHost());

            info.add(Integer.toString(fe.getEditLogPort()));
            info.add(Integer.toString(Config.http_port));

            if (fe.getHost().equals(globalStateMgr.getNodeMgr().getSelfNode().first)) {
                info.add(Integer.toString(Config.query_port));
                info.add(Integer.toString(Config.rpc_port));
            } else {
                info.add(Integer.toString(fe.getQueryPort()));
                info.add(Integer.toString(fe.getRpcPort()));
            }

            //An ipv6 address may have different format, so we compare InetSocketAddress objects instead of IP Strings.
            //e.g.  fdbd:ff1:ce00:1c26::d8 and fdbd:ff1:ce00:1c26:0:0:d8
            InetSocketAddress curAddress = new InetSocketAddress(fe.getHost(), fe.getEditLogPort());
            if (curAddress.equals(leader)) {
                info.add(FrontendNodeType.LEADER.toString());
            } else {
                info.add(fe.getRole().name());
            }

            info.add(Integer.toString(globalStateMgr.getNodeMgr().getClusterId()));
            info.add(String.valueOf(isJoin(allFe, fe)));

            if (NetUtils.isSameIP(fe.getHost(), globalStateMgr.getNodeMgr().getSelfNode().first)) {
                info.add("true");
                info.add(Long.toString(globalStateMgr.getMaxJournalId()));
            } else {
                info.add(String.valueOf(fe.isAlive()));
                info.add(Long.toString(fe.getReplayedJournalId()));
            }
            info.add(TimeUtils.longToTimeString(fe.getLastUpdateTime()));
            info.add(String.valueOf(isHelperNode(helperNodes, fe)));
            info.add(fe.getHeartbeatErrMsg());

            if (fe.isAlive()) {
                info.add(TimeUtils.longToTimeString(fe.getStartTime()));
            } else {
                info.add("NULL");
            }

            if (fe.getFeVersion() == null) {
                info.add("NULL");
            } else {
                info.add(fe.getFeVersion());
            }

            // The leader gets it with the heartbeats it sends, so only the leader shows it: an FE that was the leader
            // would otherwise show what it read before it stepped down. It is also unknown for an FE that is not
            // alive or does not report it.
            if (globalStateMgr.isLeader() && fe.isAlive() && fe.getHeapMemoryRatio() >= 0) {
                info.add(String.format("%.2f", fe.getHeapMemoryRatio()) + " %");
            } else {
                info.add("NULL");
            }

            infos.add(info);
        }
    }

    private static boolean isHelperNode(List<Pair<String, Integer>> helperNodes, Frontend fe) {
        return helperNodes.stream().anyMatch(p -> NetUtils.isSameIP(p.first, fe.getHost()) && p.second == fe.getEditLogPort());
    }

    private static boolean isJoin(List<InetSocketAddress> allFeHosts, Frontend fe) {
        for (InetSocketAddress addr : allFeHosts) {
            if (fe.getEditLogPort() != addr.getPort()) {
                return false;
            }
            String realHost = "";
            try {
                InetAddress address = addr.getAddress();
                if (null == address) {
                    LOG.warn("Failed to get InetAddress {}", addr);
                    continue;
                }
                if (InetAddressValidator.getInstance().isValid(fe.getHost())) {
                    realHost = address.getHostAddress();
                } else {
                    realHost = address.getHostName();
                }
            } catch (Exception e) {
                LOG.warn("Failed to get address hostname of fe: {} msg: {}", addr, e);
                continue;
            }
            if (NetUtils.isSameIP(fe.getHost(), realHost)) {
                return true;
            }
        }
        return false;
    }
}

