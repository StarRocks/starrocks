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

package com.starrocks.persist.image;

import com.google.protobuf.ProtocolMessageEnum;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Maps Java (and Thrift) enums to the proto enums that mirror them, by constant name.
 *
 * <p>GSON persists enums by name, and the proto enums in the persist protos are declared with the same names, so a
 * by-name mapping keeps the formats interchangeable. During recovery, an older FE can encounter
 * ordinary enum values written by a newer version.
 */
public final class ProtoEnums {
    private static final Logger LOG = LogManager.getLogger(ProtoEnums.class);

    private ProtoEnums() {
    }

    public static <P extends Enum<P> & ProtocolMessageEnum> P toProto(Enum<?> value, Class<P> protoEnum) {
        return toProto(value, protoEnum, "");
    }

    /**
     * For package-level proto enums, whose values carry the enum name as a prefix (e.g. {@code KEYS_TYPE_DUP_KEYS}
     * for {@code KeysType.DUP_KEYS}).
     */
    public static <P extends Enum<P> & ProtocolMessageEnum> P toProto(Enum<?> value, Class<P> protoEnum,
                                                                        String prefix) {
        try {
            return Enum.valueOf(protoEnum, prefix + value.name());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(protoEnum.getName() + " has no value named " + prefix + value.name()
                    + " for " + value.getDeclaringClass().getName(), e);
        }
    }

    public static <J extends Enum<J>> J fromProto(ProtocolMessageEnum value, int number, Class<J> javaEnum, J fallback) {
        return fromProto(value, number, javaEnum, "", fallback);
    }

    public static <J extends Enum<J>> J fromProto(ProtocolMessageEnum value, int number, Class<J> javaEnum,
                                                 String prefix, J fallback) {
        String name = ((Enum<?>) value).name();
        if (!name.equals("UNRECOGNIZED") && !name.endsWith("UNSPECIFIED") && name.startsWith(prefix)) {
            try {
                return Enum.valueOf(javaEnum, name.substring(prefix.length()));
            } catch (IllegalArgumentException ignored) {
                // The wire enum may have a value that this version of the Java model lacks.
            }
        }
        LOG.warn("Unknown image enum {} value {} ({}), using {}", javaEnum.getName(), number, name, fallback);
        return fallback;
    }
}
