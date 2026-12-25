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


package com.starrocks.rpc;

import com.baidu.jprotobuf.pbrpc.client.ProtobufRpcProxy;
import com.baidu.jprotobuf.pbrpc.transport.RpcClient;
import com.baidu.jprotobuf.pbrpc.transport.RpcClientOptions;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;
import com.starrocks.common.Config;
import com.starrocks.common.util.DnsCache;
import com.starrocks.service.FrontendOptions;
import com.starrocks.thrift.TNetworkAddress;
import io.netty.util.concurrent.EventExecutor;

import java.util.concurrent.ConcurrentHashMap;

public class BrpcProxy {
    // The FE main thread must be able to poll without initializing SingletonHolder or creating an RPC client.
    private static volatile EventExecutor[] monitoredEventLoops;

    private final RpcClient rpcClient;
    // TODO: Eviction
    private final ConcurrentHashMap<TNetworkAddress, PBackendService> backendServiceMap;
    private final ConcurrentHashMap<TNetworkAddress, LakeService> lakeServiceMap;

    public BrpcProxy() {
        final RpcClientOptions rpcOptions = new RpcClientOptions();
        // If false, different methods to a service endpoint use different connection pool,
        // which will create too many connections.
        // If true, all the methods to a service endpoint use the same connection pool.
        rpcOptions.setShareThreadPoolUnderEachProxy(true);
        rpcOptions.setShareChannelPool(true);
        rpcOptions.setMaxTotoal(Config.brpc_connection_pool_size);
        // After the RPC request sending, the connection will be closed,
        // if the number of total connections is greater than MaxIdleSize.
        // Therefore, MaxIdleSize shouldn't less than MaxTotal for the async requests.
        rpcOptions.setMaxIdleSize(Config.brpc_connection_pool_size);
        rpcOptions.setMaxWait(Config.brpc_idle_wait_max_time);
        rpcOptions.setJmxEnabled(true);
        rpcOptions.setReuseAddress(Config.brpc_reuse_addr);
        rpcOptions.setMinEvictableIdleTime(Config.brpc_min_evictable_idle_time_ms);
        rpcOptions.setShortConnection(Config.brpc_short_connection);
        rpcOptions.setInnerResuePool(Config.brpc_inner_reuse_pool);

        rpcClient = new RpcClient(rpcOptions);
        backendServiceMap = new ConcurrentHashMap<>();
        lakeServiceMap = new ConcurrentHashMap<>();
    }

    private static BrpcProxy getInstance() {
        return BrpcProxy.SingletonHolder.INSTANCE;
    }

    /**
     * Only used for pseudo cluster or unittest
     */
    public static void setInstance(BrpcProxy proxy) {
        BrpcProxy.SingletonHolder.INSTANCE = proxy;
        monitorEventLoops(proxy == null ? null : proxy.rpcClient);
    }

    @VisibleForTesting
    static void monitorEventLoops(RpcClient client) {
        // Jprotobuf replaces a stopped loop in its chooser, leaving the original group intact. Since the first
        // unexpected stop is fatal, the original loops suffice even if a replacement is already serving requests.
        monitoredEventLoops = Config.exit_on_brpc_client_fatal_error && client != null
                ? Iterables.toArray(client.config().group(), EventExecutor.class) : null;
    }

    // Returns -1 before the first use of the client, when monitoring is disabled, or while all loops are healthy.
    public static int getStoppedEventLoopIndex() {
        EventExecutor[] loops = monitoredEventLoops;
        if (loops != null) {
            for (int i = 0; i < loops.length; i++) {
                if (loops[i].isShuttingDown()) {
                    return i;
                }
            }
        }
        return -1;
    }

    public static TNetworkAddress convertToIpAddress(TNetworkAddress address) {
        if (!FrontendOptions.isUseFqdn()) {
            return address;
        }
        String ip = DnsCache.tryLookup(address.getHostname());
        return new TNetworkAddress(ip, address.getPort());
    }

    public static PBackendService getBackendService(TNetworkAddress address) {
        return getInstance().getBackendServiceImpl(address);
    }

    public static LakeService getLakeService(TNetworkAddress address) throws RpcException {
        return getInstance().getLakeServiceImpl(address);
    }

    public static LakeService getLakeService(String host, int port) throws RpcException {
        return getInstance().getLakeServiceImpl(new TNetworkAddress(host, port));
    }

    protected PBackendService getBackendServiceImpl(TNetworkAddress address) {
        TNetworkAddress cacheAddress = convertToIpAddress(address);
        return backendServiceMap.computeIfAbsent(cacheAddress, this::createBackendService);
    }

    protected LakeService getLakeServiceImpl(TNetworkAddress address) throws RpcException {
        try {
            TNetworkAddress cacheAddress = convertToIpAddress(address);
            return lakeServiceMap.computeIfAbsent(cacheAddress, this::createLakeService);
        } catch (Exception e) {
            throw new RpcException("fail to initialize the LakeService on node " + address.getHostname(), e);
        }
    }

    private PBackendService createBackendService(TNetworkAddress address) {
        ProtobufRpcProxy<PBackendService> proxy = new ProtobufRpcProxy<>(rpcClient, PBackendService.class);
        proxy.setHost(address.getHostname());
        proxy.setPort(address.getPort());
        return new PBackendServiceWithMetrics(
                LegacyTimeoutFuture.wrapService(proxy.proxy(), PBackendService.class));
    }

    private LakeService createLakeService(TNetworkAddress address) {
        ProtobufRpcProxy<LakeService> proxy = new ProtobufRpcProxy<>(rpcClient, LakeService.class);
        proxy.setHost(address.getHostname());
        proxy.setPort(address.getPort());
        return new LakeServiceWithMetrics(LegacyTimeoutFuture.wrapService(proxy.proxy(), LakeService.class));
    }

    private static class SingletonHolder {
        private static BrpcProxy INSTANCE = new BrpcProxy();

        static {
            monitorEventLoops(INSTANCE.rpcClient);
        }
    }
}
