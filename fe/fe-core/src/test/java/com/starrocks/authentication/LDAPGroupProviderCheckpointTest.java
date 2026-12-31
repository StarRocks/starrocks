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

package com.starrocks.authentication;

import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;

/**
 * A checkpoint loads the last image into a throwaway copy of the metadata, replays the journal on top of it,
 * saves the result as the next image and drops the copy. The LDAP group providers in that copy have to reach
 * the next image, but they must not start refreshing: the schedule lives in an executor the whole FE shares,
 * so one registered for the copy outlives it and queries the directory until the FE restarts.
 *
 * <p>Every provider here points at a closed port, so a refresh that does run fails at once.
 */
public class LDAPGroupProviderCheckpointTest {

    private static final String IN_IMAGE = "in_image";
    private static final String IN_JOURNAL = "in_journal";

    @Test
    public void testImageLoadedByCheckpointSchedulesNoRefresh() throws Exception {
        UtFrameUtils.PseudoImage image = imageWithProvider(IN_IMAGE);
        AuthenticationMgr copy = new AuthenticationMgr();

        onCheckpointThread(() -> copy.loadV2(image.getMetaBlockReader()));

        Assertions.assertNull(refreshTaskOf(copy, IN_IMAGE));
    }

    @Test
    public void testCreateReplayedByCheckpointSchedulesNoRefresh() throws Exception {
        AuthenticationMgr copy = new AuthenticationMgr();

        onCheckpointThread(() -> copy.replayCreateGroupProvider(IN_JOURNAL, ldapProperties()));

        Assertions.assertNull(refreshTaskOf(copy, IN_JOURNAL));
    }

    /** ALTER replaces the instance, so both the outgoing and the incoming one go through init(). */
    @Test
    public void testAlterReplayedByCheckpointSchedulesNoRefresh() throws Exception {
        UtFrameUtils.PseudoImage image = imageWithProvider(IN_IMAGE);
        AuthenticationMgr copy = new AuthenticationMgr();

        onCheckpointThread(() -> {
            copy.loadV2(image.getMetaBlockReader());
            copy.replayAlterGroupProvider(IN_IMAGE, alteredProperties());
        });

        Assertions.assertEquals(alteredProperties(), copy.getGroupProvider(IN_IMAGE).getProperties());
        Assertions.assertNull(refreshTaskOf(copy, IN_IMAGE));
    }

    /** destroy() now meets a provider that was initialised without a schedule; throwing would fail the checkpoint. */
    @Test
    public void testDropReplayedByCheckpointToleratesTheMissingSchedule() throws Exception {
        AuthenticationMgr copy = new AuthenticationMgr();

        onCheckpointThread(() -> {
            copy.replayCreateGroupProvider(IN_JOURNAL, ldapProperties());
            copy.replayDropGroupProvider(IN_JOURNAL);
        });

        Assertions.assertNull(copy.getGroupProvider(IN_JOURNAL));
    }

    /**
     * Skipping the schedule must not skip the provider: one missing from the copy is missing from the next
     * image, and an FE started from that image resolves no groups for anyone.
     */
    @Test
    public void testImageSavedByCheckpointKeepsTheProviders() throws Exception {
        UtFrameUtils.PseudoImage image = imageWithProvider(IN_IMAGE);
        UtFrameUtils.PseudoImage nextImage = new UtFrameUtils.PseudoImage();
        onCheckpointThread(() -> {
            AuthenticationMgr copy = new AuthenticationMgr();
            copy.loadV2(image.getMetaBlockReader());
            copy.replayCreateGroupProvider(IN_JOURNAL, ldapProperties());
            copy.replayAlterGroupProvider(IN_JOURNAL, alteredProperties());
            copy.saveV2(nextImage.getImageWriter());
        });

        AuthenticationMgr restarted = new AuthenticationMgr();
        restarted.loadV2(nextImage.getMetaBlockReader());
        try {
            Assertions.assertEquals(2, restarted.getAllGroupProviders().size());
            Assertions.assertEquals(ldapProperties(), restarted.getGroupProvider(IN_IMAGE).getProperties());
            Assertions.assertEquals(alteredProperties(), restarted.getGroupProvider(IN_JOURNAL).getProperties());
            assertRefreshIsScheduled(restarted, IN_IMAGE);
            assertRefreshIsScheduled(restarted, IN_JOURNAL);
        } finally {
            restarted.getAllGroupProviders().forEach(GroupProvider::destroy);
        }
    }

    @Test
    public void testReplayOutsideCheckpointSchedulesTheRefresh() {
        AuthenticationMgr serving = new AuthenticationMgr();
        serving.replayCreateGroupProvider(IN_JOURNAL, ldapProperties());
        try {
            assertRefreshIsScheduled(serving, IN_JOURNAL);
            serving.replayAlterGroupProvider(IN_JOURNAL, alteredProperties());
            assertRefreshIsScheduled(serving, IN_JOURNAL);
        } finally {
            serving.getAllGroupProviders().forEach(GroupProvider::destroy);
        }
    }

    private static void assertRefreshIsScheduled(AuthenticationMgr authenticationMgr, String name) {
        ScheduledFuture<?> refreshTask = refreshTaskOf(authenticationMgr, name);
        Assertions.assertNotNull(refreshTask, name);
        Assertions.assertFalse(refreshTask.isDone(), name);
    }

    /** The periodic refresh the provider registered in init(), or null if it registered none. */
    private static ScheduledFuture<?> refreshTaskOf(AuthenticationMgr authenticationMgr, String name) {
        GroupProvider provider = authenticationMgr.getGroupProvider(name);
        Assertions.assertInstanceOf(LDAPGroupProvider.class, provider, name);
        return Deencapsulation.getField(provider, "scheduleTask");
    }

    private static UtFrameUtils.PseudoImage imageWithProvider(String name) throws Exception {
        AuthenticationMgr saved = new AuthenticationMgr();
        saved.nameToGroupProviderMap.put(name, new LDAPGroupProvider(name, ldapProperties()));
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        saved.saveV2(image.getImageWriter());
        return image;
    }

    private static Map<String, String> ldapProperties() {
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "ldap");
        properties.put("ldap_conn_url", "ldap://127.0.0.1:1");
        properties.put("ldap_bind_root_dn", "cn=admin,dc=example,dc=com");
        properties.put("ldap_bind_root_pwd", "secret");
        properties.put("ldap_bind_base_dn", "dc=example,dc=com");
        properties.put("ldap_group_filter", "(objectClass=groupOfNames)");
        properties.put("ldap_user_search_attr", "uid");
        return properties;
    }

    private static Map<String, String> alteredProperties() {
        Map<String, String> properties = ldapProperties();
        properties.put("ldap_group_filter", "(objectClass=group)");
        return properties;
    }

    @FunctionalInterface
    private interface CheckpointStep {
        void run() throws Exception;
    }

    /** Makes the current thread the checkpoint thread for the duration of {@code step}. */
    private static void onCheckpointThread(CheckpointStep step) throws Exception {
        Field checkpointThreadId = GlobalStateMgr.class.getDeclaredField("checkpointThreadId");
        checkpointThreadId.setAccessible(true);
        long previous = checkpointThreadId.getLong(null);
        checkpointThreadId.setLong(null, Thread.currentThread().getId());
        try {
            Assertions.assertTrue(GlobalStateMgr.isCheckpointThread());
            step.run();
        } finally {
            checkpointThreadId.setLong(null, previous);
        }
    }
}
