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

<<<<<<< HEAD
import com.google.gson.annotations.Expose;
=======
import com.google.common.base.Ascii;
import com.google.common.base.Strings;
>>>>>>> 4c681cc ([BugFix] Match login user names literally instead of as LIKE patterns (#88949))
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.CaseSensibility;
import com.starrocks.common.PatternMatcher;
import com.starrocks.common.io.Writable;
import com.starrocks.mysql.MysqlPassword;

public class UserAuthenticationInfo implements Writable {
    protected static final String ANY_HOST = "%";
    protected static final String ANY_USER = "%";

    @SerializedName(value = "p")
    private byte[] password = MysqlPassword.EMPTY_PASSWORD;
    @SerializedName(value = "a")
    private String authPlugin = null;
    @SerializedName(value = "t")
    private String authString = null;
    @SerializedName(value = "h")
    private String origHost;
    @SerializedName(value = "u")
    private String origUser;

    @Expose(serialize = false)
    private boolean isAnyUser;
    @Expose(serialize = false)
    private boolean isAnyHost;
<<<<<<< HEAD
    @Expose(serialize = false)
    protected PatternMatcher userPattern;
    @Expose(serialize = false)
    protected PatternMatcher hostPattern;

=======
    protected PatternMatcher hostPattern;

    public UserAuthenticationInfo(UserRef user, UserAuthOption userAuthOption) {
        String authPluginUsing;
        if (userAuthOption == null || userAuthOption.getAuthPlugin() == null) {
            authPluginUsing = AuthPlugin.Server.MYSQL_NATIVE_PASSWORD.toString();
        } else {
            authPluginUsing = userAuthOption.getAuthPlugin();
        }

        this.authPlugin = authPluginUsing;
        
        if (authPluginUsing.equalsIgnoreCase(AuthPlugin.Server.MYSQL_NATIVE_PASSWORD.toString())) {
            byte[] passwordScrambled = MysqlPassword.EMPTY_PASSWORD;
            if (userAuthOption != null) {
                passwordScrambled = scramblePassword(userAuthOption.getAuthString(), userAuthOption.isPasswordPlain());
            }
            this.password = passwordScrambled;
            this.authString = null;
        } else {
            this.password = MysqlPassword.EMPTY_PASSWORD;
            this.authString = userAuthOption == null ? null : userAuthOption.getAuthString();
        }

        this.origUser = user.getUser();
        this.origHost = user.getHost();

        loadMysqlPattern();
    }

    /**
     * Match the user name literally. Unlike the host, a user name is not a pattern: '_' is an ordinary
     * character in it, so 'a_c' must not match a login as 'abc'.
     */
>>>>>>> 4c681cc ([BugFix] Match login user names literally instead of as LIKE patterns (#88949))
    public boolean matchUser(String remoteUser) {
        return isAnyUser || origUser.equals(remoteUser);
    }

<<<<<<< HEAD
=======
    /**
     * Match the user name ignoring case. Reserved for LDAP users: an LDAP server resolves the same
     * physical account no matter how the client capitalized the name, so StarRocks has to resolve the
     * same stored user for it. Native-password users must keep using {@link #matchUser(String)}.
     */
    public boolean matchUserCaseInsensitive(String remoteUser) {
        return isAnyUser || (remoteUser != null && Ascii.equalsIgnoreCase(origUser, remoteUser));
    }

    /**
     * Whether this user authenticates through the LDAP plugin, i.e. was created with
     * IDENTIFIED WITH AUTHENTICATION_LDAP_SIMPLE.
     */
    public boolean isLdapAuthPlugin() {
        return authPlugin != null
                && authPlugin.equalsIgnoreCase(AuthPlugin.Server.AUTHENTICATION_LDAP_SIMPLE.name());
    }

>>>>>>> 4c681cc ([BugFix] Match login user names literally instead of as LIKE patterns (#88949))
    public boolean matchHost(String remoteHost) {
        return isAnyHost || hostPattern.match(remoteHost);
    }

    public void analyze() throws AuthenticationException {
        isAnyUser = origUser.equals(ANY_USER);
        isAnyHost = origHost.equals(ANY_HOST);
<<<<<<< HEAD
        userPattern = PatternMatcher.createMysqlPattern(origUser, CaseSensibility.USER.getCaseSensibility());
=======
>>>>>>> 4c681cc ([BugFix] Match login user names literally instead of as LIKE patterns (#88949))
        hostPattern = PatternMatcher.createMysqlPattern(origHost, CaseSensibility.HOST.getCaseSensibility());
    }

    public byte[] getPassword() {
        return password;
    }

    public String getAuthPlugin() {
        return authPlugin;
    }

    public String getOrigHost() {
        return origHost;
    }

    public String getAuthString() {
        return authString;
    }

    public void setPassword(byte[] password) {
        this.password = password;
    }

    public void setAuthPlugin(String authPlugin) {
        this.authPlugin = authPlugin;
    }

    public void setAuthString(String authString) {
        this.authString = authString;
    }

    public void setOrigUserHost(String origUser, String origHost) throws AuthenticationException {
        this.origUser = origUser;
        this.origHost = origHost;
        analyze();
    }
}
