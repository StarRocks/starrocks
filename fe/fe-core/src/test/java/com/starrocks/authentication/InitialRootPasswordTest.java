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

import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.Config;
import com.starrocks.journal.JournalEntity;
import com.starrocks.mysql.MysqlPassword;
import com.starrocks.mysql.privilege.AuthPlugin;
import com.starrocks.persist.AlterUserInfo;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.UserAuthOption;
import com.starrocks.sql.ast.UserRef;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

public class InitialRootPasswordTest {
    private static final String PASSWORD = "Chosen-by-the-admin-1";
    private static final String HASH =
            new String(MysqlPassword.makeScrambledPassword(PASSWORD), StandardCharsets.UTF_8);

    @TempDir
    private Path metaDir;

    private String oldMetaDir;
    private GlobalStateMgr globalStateMgr;
    private AuthenticationMgr authenticationMgr;
    private InitialRootPassword initialRootPassword;

    @BeforeEach
    public void setUp() throws Exception {
        UtFrameUtils.setUpForPersistTest();
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        oldMetaDir = Config.meta_dir;
        Config.meta_dir = metaDir.toString();
        globalStateMgr = GlobalStateMgr.getCurrentState();
        authenticationMgr = new AuthenticationMgr();
        initialRootPassword = new InitialRootPassword(authenticationMgr);
    }

    @AfterEach
    public void tearDown() {
        Config.meta_dir = oldMetaDir;
        Config.initial_root_password_mode = "empty";
        Config.initial_root_password_hash = "";
        Config.initial_root_password_hash_file = "";
        UtFrameUtils.tearDownForPersisTest();
    }

    private Path passwordFile() {
        return metaDir.resolve("initial_root_password");
    }

    private void setRootPassword(AuthenticationMgr mgr, String authPlugin, String password) {
        mgr.replayAlterUser(UserIdentity.ROOT, new UserAuthenticationInfo(UserRef.ROOT,
                new UserAuthOption(authPlugin, password, true, NodePosition.ZERO)), null);
    }

    private static boolean isRootPassword(AuthenticationMgr mgr, String password) {
        return MysqlPassword.checkPlainPass(
                mgr.getUserAuthenticationInfoByUserIdentity(UserIdentity.ROOT).getPassword(), password);
    }

    private void assertFails(String expectedMessage) throws Exception {
        IllegalStateException e =
                Assertions.assertThrows(IllegalStateException.class, () -> initialRootPassword.initialize());
        Assertions.assertTrue(e.getMessage().contains(expectedMessage), e.getMessage());
        Assertions.assertTrue(authenticationMgr.isRootPasswordUnset());
        Assertions.assertTrue(UtFrameUtils.PseudoJournalReplayer.drainFollowerJournal().isEmpty());
    }

    @Test
    public void testEmptyModeChangesNothing() throws Exception {
        initialRootPassword.initialize();

        Assertions.assertTrue(authenticationMgr.isRootPasswordUnset());
        Assertions.assertFalse(Files.exists(passwordFile()));
        Assertions.assertTrue(UtFrameUtils.PseudoJournalReplayer.drainFollowerJournal().isEmpty());
    }

    @Test
    public void testGenerate() throws Exception {
        Config.initial_root_password_mode = "generate";
        initialRootPassword.initialize();

        String password = Files.readString(passwordFile()).strip();
        Assertions.assertTrue(password.matches("[A-Za-z0-9]{24}"));
        Assertions.assertEquals("rw-------",
                PosixFilePermissions.toString(Files.getPosixFilePermissions(passwordFile())));
        try (var files = Files.list(metaDir)) {
            Assertions.assertEquals(List.of(passwordFile()), files.toList());
        }
        Assertions.assertFalse(authenticationMgr.isRootPasswordUnset());
        Assertions.assertTrue(isRootPassword(authenticationMgr, password));

        // One journal entry, which older FEs know too, sets the password on the other FEs and never holds the cleartext.
        List<JournalEntity> journal = UtFrameUtils.PseudoJournalReplayer.drainFollowerJournal();
        Assertions.assertEquals(1, journal.size());
        Assertions.assertEquals(OperationType.OP_ALTER_USER_V2, journal.get(0).opCode());
        AlterUserInfo info = (AlterUserInfo) journal.get(0).data();
        Assertions.assertFalse(GsonUtils.GSON.toJson(info).contains(password));
        AuthenticationMgr follower = new AuthenticationMgr();
        follower.replayAlterUser(info.getUserIdentity(), info.getAuthenticationInfo(), info.getProperties());
        Assertions.assertTrue(isRootPassword(follower, password));
    }

    @Test
    public void testGenerateAgainIfPasswordWasNotCommitted() throws Exception {
        Config.initial_root_password_mode = "generate";
        EditLog editLog = globalStateMgr.getEditLog();
        EditLog failingEditLog = spy(editLog);
        doThrow(new RuntimeException("journal write failed")).when(failingEditLog).logAlterUser(any(), any());
        globalStateMgr.setEditLog(failingEditLog);
        try {
            Assertions.assertThrows(RuntimeException.class, () -> initialRootPassword.initialize());
        } finally {
            globalStateMgr.setEditLog(editLog);
        }
        Assertions.assertTrue(authenticationMgr.isRootPasswordUnset());
        String lostPassword = Files.readString(passwordFile()).strip();

        // The next leader on this FE finds the file of the first attempt and replaces it.
        initialRootPassword.initialize();
        String password = Files.readString(passwordFile()).strip();
        Assertions.assertNotEquals(lostPassword, password);
        Assertions.assertTrue(isRootPassword(authenticationMgr, password));
    }

    @Test
    public void testGenerateFailsIfFileCannotBeWritten() throws Exception {
        Config.initial_root_password_mode = "generate";
        Config.meta_dir = metaDir.resolve("missing").toString();
        assertFails("failed to write the generated password of root to " + Config.meta_dir);
    }

    @Test
    public void testHashFromConfig() throws Exception {
        Config.initial_root_password_mode = "hash";
        Config.initial_root_password_hash = HASH;
        initialRootPassword.initialize();

        Assertions.assertTrue(isRootPassword(authenticationMgr, PASSWORD));
        Assertions.assertFalse(Files.exists(passwordFile()));
        Assertions.assertEquals(1, UtFrameUtils.PseudoJournalReplayer.drainFollowerJournal().size());
    }

    @Test
    public void testHashFromFile() throws Exception {
        Path hashFile = metaDir.resolve("hash");
        Files.writeString(hashFile, HASH.toLowerCase() + "\n");
        Config.initial_root_password_mode = "HASH";
        Config.initial_root_password_hash_file = hashFile.toString();
        initialRootPassword.initialize();

        Assertions.assertTrue(isRootPassword(authenticationMgr, PASSWORD));
    }

    @Test
    public void testInvalidHashIsRejected() throws Exception {
        Config.initial_root_password_mode = "hash";
        assertFails("exactly one of 'initial_root_password_hash' and 'initial_root_password_hash_file' must be set");

        Path hashFile = metaDir.resolve("hash");
        Config.initial_root_password_hash_file = hashFile.toString();
        assertFails("failed to read 'initial_root_password_hash_file' " + hashFile);

        Files.writeString(hashFile, "\n");
        assertFails("'initial_root_password_hash_file' " + hashFile + " is empty");

        // A cleartext password put there by mistake must not end up in the log.
        Files.writeString(hashFile, PASSWORD);
        assertFails("'initial_root_password_hash_file' " + hashFile + " is not a MySQL native password hash");
        Throwable e = Assertions.assertThrows(IllegalStateException.class, () -> initialRootPassword.initialize());
        for (; e != null; e = e.getCause()) {
            Assertions.assertFalse(e.toString().contains(PASSWORD), e.toString());
        }

        Files.writeString(hashFile, HASH);
        Config.initial_root_password_hash = HASH;
        assertFails("exactly one of 'initial_root_password_hash' and 'initial_root_password_hash_file' must be set");

        Config.initial_root_password_hash_file = "";
        Config.initial_root_password_hash = HASH.substring(0, HASH.length() - 1) + "G";
        assertFails("'initial_root_password_hash' is not a MySQL native password hash");
    }

    @Test
    public void testExistingRootCredentialIsKept() throws Exception {
        // The hash is not configured any more, which must not matter once root has a password.
        for (String mode : List.of("generate", "hash")) {
            Config.initial_root_password_mode = mode;

            setRootPassword(authenticationMgr, null, "existing");
            initialRootPassword.initialize();
            Assertions.assertTrue(isRootPassword(authenticationMgr, "existing"));

            setRootPassword(authenticationMgr, AuthPlugin.Server.AUTHENTICATION_LDAP_SIMPLE.name(), "uid=root");
            initialRootPassword.initialize();
            Assertions.assertEquals("uid=root",
                    authenticationMgr.getUserAuthenticationInfoByUserIdentity(UserIdentity.ROOT).getAuthString());
        }
        Assertions.assertFalse(Files.exists(passwordFile()));
        Assertions.assertTrue(UtFrameUtils.PseudoJournalReplayer.drainFollowerJournal().isEmpty());

        // The same if a client sets the password after the leader looked.
        setRootPassword(authenticationMgr, null, "existing");
        Assertions.assertFalse(authenticationMgr.initRootPassword(HASH));
        Assertions.assertTrue(isRootPassword(authenticationMgr, "existing"));
    }
}
