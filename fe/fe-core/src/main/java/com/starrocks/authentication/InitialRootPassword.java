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

import com.google.common.base.Strings;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorReportException;
import com.starrocks.mysql.MysqlPassword;
import com.starrocks.service.FrontendOptions;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.util.Locale;
import java.util.Set;

/**
 * Sets the password of the built-in root user as {@code initial_root_password_mode} says, if root has none.
 * <p>
 * A new leader calls {@link #initialize()} before it marks itself ready. On a new cluster no FE has opened a client
 * port by then, so nobody can log in as root with an empty password.
 * <p>
 * FE leaves the file that mode {@code generate} writes in place. The administrator deletes it after changing the
 * password.
 */
public class InitialRootPassword {
    private static final Logger LOG = LogManager.getLogger(InitialRootPassword.class);

    private static final String FILE_NAME = "initial_root_password";

    private static final int GENERATED_PASSWORD_LENGTH = 24;
    private static final String GENERATED_PASSWORD_CHARS =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

    private final AuthenticationMgr authenticationMgr;

    public InitialRootPassword(AuthenticationMgr authenticationMgr) {
        this.authenticationMgr = authenticationMgr;
    }

    /**
     * Must run on the leader, after it has replayed the journal and can write it, and before it is ready.
     *
     * @throws IllegalStateException if the mode has to be applied and cannot be. The FE must not serve then.
     */
    public void initialize() {
        String mode = Config.initial_root_password_mode.toLowerCase(Locale.ROOT);
        if (mode.equals("empty") || !authenticationMgr.isRootPasswordUnset()) {
            return;
        }
        switch (mode) {
            case "hash" -> {
                if (authenticationMgr.initRootPassword(loadConfiguredHash())) {
                    LOG.info("initialized the password of root from the configured hash");
                }
            }
            case "generate" -> initializeWithGeneratedPassword();
            default -> throw new IllegalStateException("unknown 'initial_root_password_mode': " + mode);
        }
    }

    private void initializeWithGeneratedPassword() {
        String password = generatePassword();
        Path file = Path.of(Config.meta_dir, FILE_NAME);
        // The file goes first: a password that is committed but not on disk would be lost to everyone.
        try {
            writeFile(file, password);
        } catch (IOException e) {
            throw new IllegalStateException("failed to write the generated password of root to " + file, e);
        }
        String hash = new String(MysqlPassword.makeScrambledPassword(password), StandardCharsets.UTF_8);
        if (authenticationMgr.initRootPassword(hash)) {
            LOG.info("generated the initial password of root and wrote it to {} on FE {}. " +
                    "Change the password of root, and then delete the file.",
                    file, FrontendOptions.getLocalHostAddress());
        }
    }

    // The messages name the source of a bad hash but never quote it.
    private static String loadConfiguredHash() {
        String hash = Config.initial_root_password_hash;
        String hashFile = Config.initial_root_password_hash_file;
        if (Strings.isNullOrEmpty(hash) == Strings.isNullOrEmpty(hashFile)) {
            throw new IllegalStateException("'initial_root_password_mode' is hash, so exactly one of " +
                    "'initial_root_password_hash' and 'initial_root_password_hash_file' must be set");
        }

        String source = "'initial_root_password_hash'";
        if (!Strings.isNullOrEmpty(hashFile)) {
            source = "'initial_root_password_hash_file' " + hashFile;
            try {
                hash = Files.readString(Path.of(hashFile)).strip();
            } catch (IOException e) {
                throw new IllegalStateException("failed to read " + source, e);
            }
        }
        if (hash.isEmpty()) {
            throw new IllegalStateException(source + " is empty");
        }
        try {
            MysqlPassword.checkPassword(hash);
        } catch (ErrorReportException e) {
            throw new IllegalStateException(source + " is not a MySQL native password hash, " +
                    "which is '*' followed by 40 hexadecimal digits");
        }
        return hash;
    }

    private static String generatePassword() {
        SecureRandom random = new SecureRandom();
        StringBuilder password = new StringBuilder(GENERATED_PASSWORD_LENGTH);
        for (int i = 0; i < GENERATED_PASSWORD_LENGTH; i++) {
            password.append(GENERATED_PASSWORD_CHARS.charAt(random.nextInt(GENERATED_PASSWORD_CHARS.length())));
        }
        return password.toString();
    }

    // Replaces a file left by an earlier attempt that did not commit its password. The new file is complete, durable
    // and readable only by the FE user when it appears under its name.
    private static void writeFile(Path file, String password) throws IOException {
        Path tmpFile = file.resolveSibling(FILE_NAME + ".tmp");
        Files.deleteIfExists(tmpFile);
        try (FileChannel channel = FileChannel.open(tmpFile,
                Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE),
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")))) {
            ByteBuffer buffer = ByteBuffer.wrap((password + "\n").getBytes(StandardCharsets.UTF_8));
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
        }
        Files.move(tmpFile, file, StandardCopyOption.ATOMIC_MOVE);
        try (FileChannel dir = FileChannel.open(file.getParent(), StandardOpenOption.READ)) {
            dir.force(true);
        }
    }
}
