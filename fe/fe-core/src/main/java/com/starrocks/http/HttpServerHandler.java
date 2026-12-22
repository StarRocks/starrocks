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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/http/HttpServerHandler.java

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

package com.starrocks.http;

import com.starrocks.common.Config;
import com.starrocks.http.action.IndexAction;
import com.starrocks.http.action.NotFoundAction;
import com.starrocks.qe.ConnectScheduler;
import com.starrocks.service.ExecuteEnv;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.DecoderResult;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.util.AttributeKey;
import io.netty.util.ReferenceCountUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

public class HttpServerHandler extends ChannelInboundHandlerAdapter {
    private static final Logger LOG = LogManager.getLogger(HttpServerHandler.class);
    // All Execute SQL Actions within this channel share the same ConnectContext, while other Actions create a new ConnectContext
    // each time. The lifecycle of the shared ConnectContext for Execute SQL Actions is the same as that of the channel.
    public static final AttributeKey<HttpConnectContext> HTTP_SQL_CONNECT_CONTEXT_ATTRIBUTE_KEY =
            AttributeKey.valueOf("httpContextKey");
    protected HttpRequest request = null;
    private final ActionController controller;
    private final Executor executor;
    // A client that pipelines more requests than this behind a slow one loses the connection rather than piling
    // them up in memory.
    private static final int MAX_WAITING_REQUESTS = 8;
    // The requests a client pipelined while an earlier one of this connection was still being handled on the
    // executor, in the order they came. A request is handled only once the one before it is done, so the client
    // gets its responses in order and none lands inside a response still being written. Event loop only.
    private final Queue<HttpRequest> waiting = new ArrayDeque<>();
    // Whether a request of this connection is being handled on the executor. Event loop only.
    private boolean busy = false;

    public HttpServerHandler(ActionController controller, Executor executor) {
        super();
        this.controller = controller;
        this.executor = executor;
    }

    @Override
    public void channelReadComplete(ChannelHandlerContext ctx) {
        ctx.flush();
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if ((busy || !waiting.isEmpty()) && msg instanceof HttpRequest) {
            if (waiting.size() >= MAX_WAITING_REQUESTS) {
                LOG.warn("closing the connection from {}: more than {} pipelined requests are waiting",
                        ctx.channel().remoteAddress(), MAX_WAITING_REQUESTS);
                ReferenceCountUtil.release(msg);
                ctx.close();
                return;
            }
            // Released once it has been handled, or when the connection closes.
            waiting.add((HttpRequest) msg);
            return;
        }
        handle(ctx, msg);
    }

    private void handle(ChannelHandlerContext ctx, Object msg) {
        try {
            if (!(msg instanceof HttpRequest)) {
                return;
            }

            this.request = (HttpRequest) msg;
            if (LOG.isDebugEnabled()) {
                LOG.debug("request: url:[{}]", WebUtils.sanitizeHttpReqUriForLog(request.uri()));
            }
            try {
                validateRequest(ctx, request);
            } catch (Exception e) {
                LOG.warn("accept bad request: {}, error: {}", WebUtils.sanitizeHttpReqUriForLog(request.uri()),
                        e.getMessage(), e);
                writeResponse(ctx, HttpResponseStatus.BAD_REQUEST, "Bad Request. <br/> " + e.getMessage());
                return;
            }

            BaseRequest req = new BaseRequest(ctx, request);
            BaseAction action;
            try {
                action = getAction(req);
            } catch (IllegalArgumentException e) {
                // A uri that cannot be parsed or decoded, e.g. with a malformed escape like %ZZ. The message of
                // the exception quotes the whole uri, whose query may hold a credential, so neither the message
                // nor the exception is logged or sent back.
                LOG.warn("accept bad request uri: {}, error: {}", WebUtils.sanitizeHttpReqUriForLog(request.uri()),
                        uriErrorReason(e));
                writeResponse(ctx, HttpResponseStatus.BAD_REQUEST, "Bad Request. <br/> Invalid request uri.");
                return;
            }
            if (action.isSqlAction()) {
                req.setConnectContext(ctx.channel().attr(HTTP_SQL_CONNECT_CONTEXT_ATTRIBUTE_KEY).get());
            } else {
                req.setConnectContext(new HttpConnectContext());
            }

            if (action != null) {
                if (LOG.isDebugEnabled()) {
                    LOG.debug("action: {} ", action.getClass().getName());
                }
                if (action.supportAsyncHandler()) {
                    handleActionAsync(req, action);
                } else {
                    handleActionSync(req, action);
                }
            }
        } finally {
            ReferenceCountUtil.release(msg);
        }
    }

    private void handleActionSync(BaseRequest request, BaseAction action) {
        RequestHandlingWatch watch = new RequestHandlingWatch(request, false);
        try {
            action.handleRequest(request);
        } catch (Exception e) {
            handleException(request, e);
        } finally {
            watch.finish();
        }
    }

    private void handleActionAsync(BaseRequest request, BaseAction action) {
        RequestHandlingWatch watch = new RequestHandlingWatch(request, true);
        busy = true;
        try {
            executor.execute(() -> {
                try {
                    // The SQL actions on a channel share one ConnectContext for as long as the channel lives; they
                    // never run on it at once, since a connection's requests are handled one at a time.
                    action.handleRequest(request);
                } catch (Throwable t) {
                    // An Error, such as an OutOfMemoryError while building a response, would otherwise end this
                    // thread without an answer and leave the client waiting on an open connection.
                    handleException(request, t);
                } finally {
                    try {
                        // HttpServerHandler will flush automatically in channelReadComplete. For synchronous
                        // handling, the response is written in channelRead which is before channelReadComplete, so no
                        // need to trigger flush manually. But for asynchronous handling, the response can be written
                        // after channelReadComplete, so we need to trigger the flush manually.
                        request.getContext().flush();
                        watch.finish();
                    } finally {
                        handleNextRequest(request.getContext());
                    }
                }
            });
        } catch (Exception exception) {
            busy = false;
            handleException(request, exception);
            watch.finish();
        }
    }

    // Once a request is done on the executor, goes back to the event loop, where the writes the request queued
    // go out first, and handles the requests that waited for it there.
    private void handleNextRequest(ChannelHandlerContext ctx) {
        try {
            ctx.executor().execute(() -> {
                busy = false;
                boolean handled = false;
                HttpRequest next;
                while (!busy && ctx.channel().isActive() && (next = waiting.poll()) != null) {
                    handled = true;
                    try {
                        handle(ctx, next);
                    } catch (Throwable t) {
                        // What netty does for a failure in channelRead; closing releases the rest.
                        exceptionCaught(ctx, t);
                        return;
                    }
                }
                if (!ctx.channel().isActive()) {
                    // Nothing is left to answer on a connection that is gone.
                    releaseWaiting();
                } else if (handled) {
                    // No read is going on whose end would flush what a waiting request wrote.
                    ctx.flush();
                }
            });
        } catch (RejectedExecutionException e) {
            // The event loop is shutting down with the connection, which releases the waiting requests.
        }
    }

    private void releaseWaiting() {
        HttpRequest waitingRequest;
        while ((waitingRequest = waiting.poll()) != null) {
            ReferenceCountUtil.release(waitingRequest);
        }
    }

    private void handleException(BaseRequest request, Throwable exception) {
        writeResponse(request.getContext(), HttpResponseStatus.INTERNAL_SERVER_ERROR,
                String.format("failed to handle request, error: %s:%s ", exception.getClass(), exception.getMessage()));
        if (exception instanceof Error) {
            LOG.warn("Failed to handle request: {}", WebUtils.sanitizeHttpReqUriForLog(request.getRequest().uri()),
                    exception);
        } else if (LOG.isDebugEnabled()) {
            LOG.debug("Failed to handle request: {}", WebUtils.sanitizeHttpReqUriForLog(request.getRequest().uri()),
                    exception);
        }
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        HttpServerHandlerMetrics.getInstance().httpConnectionsNum.increase(1L);
        // create HttpConnectContext when channel is established, and store it in channel attr
        ctx.channel().attr(HTTP_SQL_CONNECT_CONTEXT_ATTRIBUTE_KEY).setIfAbsent(new HttpConnectContext());
        super.channelActive(ctx);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        HttpServerHandlerMetrics.getInstance().httpConnectionsNum.increase(-1L);
        releaseWaiting();
        HttpConnectContext context = ctx.channel().attr(HTTP_SQL_CONNECT_CONTEXT_ATTRIBUTE_KEY).get();
        if (context != null) {
            // Do NOT gate on isRegistered(): that flag is set AFTER
            // ConnectScheduler.registerConnection adds the context to the map, and
            // ExecuteSqlAction runs catalog/db/parse work before calling
            // registerContextOnce at all. If channelInactive fires inside either
            // window, isRegistered() returns false and the context is stranded in
            // connectionMap forever, which manifests as ConnectContext.checkTimeout
            // repeatedly trying to kill a connection whose TCP socket is already
            // gone. unregisterConnection is safe to call with a never-registered
            // context because it uses an identity-aware remove — it will only drop
            // the entry if the mapping at our connectionId is actually this context.
            // The scheduler is null only when ExecuteEnv.setup() never ran (unit tests).
            ConnectScheduler scheduler = ExecuteEnv.getInstance().getScheduler();
            if (scheduler != null) {
                scheduler.unregisterConnection(context);
            }
        }
        super.channelInactive(ctx);
    }

    private void validateRequest(ChannelHandlerContext ctx, HttpRequest request) {
        DecoderResult decoderResult = request.decoderResult();
        if (decoderResult.isFailure()) {
            throw new HttpRequestException(decoderResult.cause().getMessage());
        }
    }

    private void writeResponse(ChannelHandlerContext context, HttpResponseStatus status, String content) {
        FullHttpResponse responseObj = new DefaultFullHttpResponse(
                HttpVersion.HTTP_1_1,
                status,
                Unpooled.wrappedBuffer(content.getBytes()));
        responseObj.headers().set(HttpHeaderNames.CONTENT_TYPE.toString(), "text/html");
        responseObj.headers().set(HttpHeaderNames.CONTENT_LENGTH.toString(), responseObj.content().readableBytes());
        context.writeAndFlush(responseObj).addListener(ChannelFutureListener.CLOSE);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        LOG.warn(String.format("[remote=%s] Exception caught: %s",
                ctx.channel().remoteAddress(), cause.getMessage()), cause);
        ctx.close();
    }

    // Why the uri could not be parsed, without quoting it.
    private static String uriErrorReason(IllegalArgumentException e) {
        if (e.getCause() instanceof URISyntaxException) {
            return ((URISyntaxException) e.getCause()).getReason();
        }
        return e.getClass().getSimpleName();
    }

    private BaseAction getAction(BaseRequest request) {
        String uri = request.getRequest().uri();
        String baseUri = URI.create(uri).getPath();
        // ignore this request, which is a default request from client's browser.
        if (baseUri.endsWith("/favicon.ico")) {
            return NotFoundAction.getNotFoundAction();
        } else if (baseUri.equals("/")) {
            return new IndexAction(controller);
        }

        // Map<String, String> params = Maps.newHashMap();
        BaseAction action = (BaseAction) controller.getHandler(request);
        if (action == null) {
            action = NotFoundAction.getNotFoundAction();
        }

        return action;
    }

    private static class RequestHandlingWatch {
        private final BaseRequest request;
        private final boolean asyncHandling;
        private final long startTime;

        public RequestHandlingWatch(BaseRequest request, boolean asyncHandling) {
            this.request = request;
            this.asyncHandling = asyncHandling;
            this.startTime = System.currentTimeMillis();
            HttpServerHandlerMetrics.getInstance().handlingRequestsNum.increase(1L);
            if (asyncHandling) {
                // HttpServerHandler will release the request object after channelRead finishes. To ensure
                // the request object can be accessed in the async executor safely, retain the request.
                ReferenceCountUtil.retain(request.getRequest());
            }
        }

        public void finish() {
            long latency = System.currentTimeMillis() - startTime;
            HttpServerHandlerMetrics.getInstance().handlingRequestsNum.increase(-1L);
            HttpServerHandlerMetrics.getInstance().requestHandleLatencyMs.update(latency);
            if (latency >= Config.http_slow_request_threshold_ms) {
                LOG.warn("receive slow http request. uri: {}, startTime: {}, latency: {} ms",
                        WebUtils.sanitizeHttpReqUriForLog(request.getRequest().uri()), startTime, latency);
            }
            if (asyncHandling) {
                ReferenceCountUtil.release(request.getRequest());
            }
        }

    }
}
