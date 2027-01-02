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

package com.starrocks.proc;

import com.google.common.collect.Lists;
import com.sleepycat.je.rep.ReplicatedEnvironment;
import com.sleepycat.je.rep.ReplicationGroup;
import com.sleepycat.je.rep.ReplicationNode;
import com.starrocks.common.Pair;
import com.starrocks.common.proc.FrontendsProcNode;
import com.starrocks.ha.BDBHA;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.ha.HAProtocol;
import com.starrocks.journal.bdbje.BDBEnvironment;
import com.starrocks.memory.ProcessMemoryStats;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.system.Frontend;
import com.starrocks.system.FrontendHbResponse;
import mockit.Expectations;
import mockit.Injectable;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

public class FrontendsProcNodeTest {

    private InetSocketAddress socketAddr1;

    // Build a real address instead of mocking InetAddress: JDK 19+ makes InetAddress a sealed
    // class, which JMockit 1.x cannot redefine. An address created with an explicit host name
    // returns that name from getHostName() without a reverse lookup, and getHostAddress()
    // returns the literal IP, which is all isJoin() needs.
    private void mockAddress() throws UnknownHostException {
        InetAddress addr1 = InetAddress.getByAddress("sandbox", new byte[] {127, 0, 0, 1});
        socketAddr1 = new InetSocketAddress(addr1, 1000);
    }

    @Test
    public void testIsJoin() throws ClassNotFoundException,
            NoSuchMethodException,
            SecurityException,
            IllegalAccessException,
            IllegalArgumentException,
            InvocationTargetException,
            UnknownHostException {
        mockAddress();
        List<InetSocketAddress> list = new ArrayList<InetSocketAddress>();
        list.add(socketAddr1);

        Class<?> clazz = Class.forName(FrontendsProcNode.class.getName());
        Method isJoin = clazz.getDeclaredMethod("isJoin", List.class, Frontend.class);
        isJoin.setAccessible(true);

        Frontend feCouldNotFoundByPort = new Frontend(FrontendNodeType.LEADER, "test", "127.0.0.1", 2000);
        boolean result = (boolean) isJoin.invoke(FrontendsProcNode.class, list, feCouldNotFoundByPort);
        Assertions.assertFalse(result);

        Frontend feCouldFoundByIP = new Frontend(FrontendNodeType.LEADER, "test", "127.0.0.1", 1000);
        boolean result1 = (boolean) isJoin.invoke(FrontendsProcNode.class, list, feCouldFoundByIP);
        Assertions.assertTrue(result1);

        Frontend feCouldNotFoundByIP = new Frontend(FrontendNodeType.LEADER, "test", "127.0.0.2", 1000);
        boolean result2 = (boolean) isJoin.invoke(FrontendsProcNode.class, list, feCouldNotFoundByIP);
        Assertions.assertTrue(!result2);

        Frontend feCouldFoundByHostName = new Frontend(FrontendNodeType.LEADER, "test", "sandbox", 1000);
        boolean result3 = (boolean) isJoin.invoke(FrontendsProcNode.class, list, feCouldFoundByHostName);
        Assertions.assertTrue(result3);

        Frontend feCouldNotFoundByHostName = new Frontend(FrontendNodeType.LEADER, "test", "sandbox1", 1000);
        boolean result4 = (boolean) isJoin.invoke(FrontendsProcNode.class, list, feCouldNotFoundByHostName);
        Assertions.assertTrue(!result4);

        // Cover the following case:
        // 1. dns name `A.B` can be resolved
        // 2. `A.B` added to FE
        // 3. dns name `A.B` is removed from DNS server, can't be resolved any more
        // 4. run `show frontends`
        list.add(InetSocketAddress.createUnresolved("hostname.can.not.be.resolved", 9010));
        boolean result5 = (boolean) isJoin.invoke(FrontendsProcNode.class, list, feCouldNotFoundByHostName);
        Assertions.assertTrue(!result5);
    }

    @Test
    public void testIPTitle() {
        Assertions.assertTrue(FrontendsProcNode.TITLE_NAMES.get(2).equals("IP"));
    }

    @Test
    public void testLeaderUsesLocalGroup(@Mocked GlobalStateMgr state, @Mocked NodeMgr nodes,
                                         @Injectable BDBEnvironment env, @Injectable ReplicatedEnvironment je,
                                         @Injectable ReplicationGroup group, @Injectable ReplicationNode master,
                                         @Injectable ReplicationNode follower, @Injectable ReplicationNode observer) {
        BDBHA ha = new BDBHA(env, "master");
        Frontend self = aliveFrontend("master", "192.168.1.1", 37.5);
        Frontend stopped = new Frontend(FrontendNodeType.FOLLOWER, "peer", "stopped.invalid", 9011);
        Frontend secondary = new Frontend(FrontendNodeType.OBSERVER, "observer", "192.168.1.3", 9010);
        Frontend joining = new Frontend(FrontendNodeType.FOLLOWER, "joining", "192.168.1.4", 9010);
        new Expectations() {
            {
                state.isLeader();
                result = true;
                state.getHaProtocol();
                result = ha;
                state.getNodeMgr();
                result = nodes;
                state.getMaxJournalId();
                result = 42L;
                nodes.getSelfNode();
                result = Pair.create("192.168.1.1", 9010);
                nodes.getNodeName();
                result = "master";
                nodes.getHelperNodes();
                result = List.of(Pair.create("stopped.invalid", 9011));
                nodes.getFrontends(null);
                result = List.of(self, stopped, secondary, joining);
                env.getReplicationGroupAdmin();
                times = 0;
                env.getReplicatedEnvironment();
                result = je;
                je.getState();
                result = ReplicatedEnvironment.State.MASTER;
                je.getGroup();
                result = group;
                times = 1;
                group.getElectableNodes();
                result = Set.of(master, follower);
                group.getSecondaryNodes();
                result = Set.of(observer);
                master.getName();
                result = "master";
                follower.getName();
                result = "peer";
                observer.getName();
                result = "observer";
            }
        };

        List<List<String>> rows = new ArrayList<>();
        FrontendsProcNode.getFrontendsInfo(state, rows);
        List<String> columns = FrontendsProcNode.TITLE_NAMES;
        Assertions.assertEquals("LEADER", rows.get(0).get(columns.indexOf("Role")));
        Assertions.assertEquals("42", rows.get(0).get(columns.indexOf("ReplayedJournalId")));
        Assertions.assertEquals("37.50 %", rows.get(0).get(columns.indexOf("HeapMemoryRatio")));
        Assertions.assertEquals("true", rows.get(1).get(columns.indexOf("Join")));
        Assertions.assertEquals("false", rows.get(1).get(columns.indexOf("Alive")));
        Assertions.assertEquals("true", rows.get(1).get(columns.indexOf("IsHelper")));
        Assertions.assertEquals("OBSERVER", rows.get(2).get(columns.indexOf("Role")));
        Assertions.assertEquals("true", rows.get(2).get(columns.indexOf("Join")));
        Assertions.assertEquals("false", rows.get(3).get(columns.indexOf("Join")));
    }

    @Test
    public void testDiscardLocalGroupOnDemotion(@Injectable BDBEnvironment env, @Injectable ReplicatedEnvironment je,
                                               @Injectable ReplicationGroup group, @Injectable ReplicationNode master) {
        new Expectations() {
            {
                env.getReplicatedEnvironment();
                result = je;
                je.getState();
                result = ReplicatedEnvironment.State.MASTER;
                result = ReplicatedEnvironment.State.REPLICA;
                times = 2;
                je.getGroup();
                result = group;
                group.getElectableNodes();
                result = Set.of(master);
                master.getName();
                result = "master";
            }
        };

        Assertions.assertTrue(new BDBHA(env, "master").getLocalFrontendNamesOnMaster().isEmpty());
    }

    @Test
    public void testHeapMemoryRatio(@Mocked GlobalStateMgr globalStateMgr, @Mocked NodeMgr nodeMgr,
                                    @Mocked HAProtocol haProtocol) {
        // The column goes last, so what reads the columns before it by position keeps working.
        int column = FrontendsProcNode.TITLE_NAMES.size() - 1;
        Assertions.assertEquals("HeapMemoryRatio", FrontendsProcNode.TITLE_NAMES.get(column));

        Frontend reporting = aliveFrontend("reporting", "192.168.1.1", 37.5);
        // An FE from before the value does not report it.
        Frontend older = aliveFrontend("older", "192.168.1.2", ProcessMemoryStats.UNKNOWN);
        // The value an FE reported before it died says nothing about it now.
        Frontend dead = aliveFrontend("dead", "192.168.1.3", 37.5);
        dead.setAlive(false);

        List<List<String>> infos = frontendsInfo(globalStateMgr, nodeMgr, haProtocol, true, reporting, older, dead);

        Assertions.assertEquals(3, infos.size());
        for (List<String> info : infos) {
            Assertions.assertEquals(FrontendsProcNode.TITLE_NAMES.size(), info.size());
        }
        Assertions.assertEquals("37.50 %", infos.get(0).get(column));
        Assertions.assertEquals("NULL", infos.get(1).get(column));
        Assertions.assertEquals("NULL", infos.get(2).get(column));
    }

    @Test
    public void testHeapMemoryRatioOnNonLeader(@Mocked GlobalStateMgr globalStateMgr, @Mocked NodeMgr nodeMgr,
                                               @Mocked HAProtocol haProtocol) {
        int column = FrontendsProcNode.TITLE_NAMES.size() - 1;
        // An FE that was the leader still holds what its heartbeats read before it stepped down. SHOW PROC
        // '/frontends' runs on the FE it is sent to, and must not show those values as current.
        Frontend self = aliveFrontend("self", "192.168.1.1", 37.5);
        Frontend other = aliveFrontend("other", "192.168.1.2", 12.34);

        List<List<String>> infos = frontendsInfo(globalStateMgr, nodeMgr, haProtocol, false, self, other);

        Assertions.assertEquals(2, infos.size());
        Assertions.assertEquals("NULL", infos.get(0).get(column));
        Assertions.assertEquals("NULL", infos.get(1).get(column));
    }

    private static List<List<String>> frontendsInfo(GlobalStateMgr globalStateMgr, NodeMgr nodeMgr, HAProtocol haProtocol,
                                                    boolean isLeader, Frontend... frontends) {
        new Expectations() {
            {
                globalStateMgr.isLeader();
                result = isLeader;
                globalStateMgr.getHaProtocol();
                result = haProtocol;
                haProtocol.getElectableNodes(true);
                result = new ArrayList<InetSocketAddress>();
                haProtocol.getObserverNodes();
                result = new ArrayList<InetSocketAddress>();
                globalStateMgr.getNodeMgr();
                result = nodeMgr;
                nodeMgr.getHelperNodes();
                result = new ArrayList<Pair<String, Integer>>();
                nodeMgr.getFrontends(null);
                result = Lists.newArrayList(frontends);
                nodeMgr.getSelfNode();
                result = Pair.create("192.168.1.9", 9010);
            }
        };

        List<List<String>> infos = new ArrayList<>();
        FrontendsProcNode.getFrontendsInfo(globalStateMgr, infos);
        return infos;
    }

    private static Frontend aliveFrontend(String name, String host, double heapMemoryRatio) {
        Frontend fe = new Frontend(FrontendNodeType.FOLLOWER, name, host, 9010);
        FrontendHbResponse hbResponse = new FrontendHbResponse(name, 9030, 9020, 1L, System.currentTimeMillis(), 1L,
                "version", 0.0f, 1, "");
        hbResponse.setHeapMemoryRatio(heapMemoryRatio);
        fe.handleHbResponse(hbResponse, true);
        Assertions.assertTrue(fe.isAlive());
        return fe;
    }
}
