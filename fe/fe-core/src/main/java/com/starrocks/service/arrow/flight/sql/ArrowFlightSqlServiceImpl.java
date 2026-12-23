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

package com.starrocks.service.arrow.flight.sql;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.RemovalNotification;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.starrocks.authorization.SecurityPolicyRewriteRule;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.InvalidConfException;
import com.starrocks.common.Pair;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.arrow.flight.sql.session.ArrowFlightSqlSessionManager;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TUniqueId;
import io.grpc.ManagedChannel;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import io.netty.handler.ssl.SslContextBuilder;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.CloseSessionRequest;
import org.apache.arrow.flight.CloseSessionResult;
import org.apache.arrow.flight.Criteria;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightConstants;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightGrpcUtils;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpSessionOptionValueVisitor;
import org.apache.arrow.flight.PutResult;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.SchemaResult;
import org.apache.arrow.flight.SetSessionOptionsRequest;
import org.apache.arrow.flight.SetSessionOptionsResult;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.auth2.BearerCredentialWriter;
import org.apache.arrow.flight.grpc.CredentialCallOption;
import org.apache.arrow.flight.sql.FlightSqlProducer;
import org.apache.arrow.flight.sql.FlightSqlUtils;
import org.apache.arrow.flight.sql.SqlInfoBuilder;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.util.VisibleForTesting;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import javax.net.ssl.SSLException;

public class ArrowFlightSqlServiceImpl implements FlightSqlProducer, AutoCloseable {
    private static final Logger LOG = LogManager.getLogger(ArrowFlightSqlServiceImpl.class);
    private final BufferAllocator rootAllocator = new RootAllocator();
    private final ArrowFlightSqlSessionManager sessionManager;
    private final ArrowFlightSqlTlsConfig tlsConfig;
    private final ArrowFlightSqlTicketManager ticketManager;
    private final SqlInfoBuilder sqlInfoBuilder;
    private final Cache<String, FlightClient> clientCache = CacheBuilder.newBuilder()
            .maximumSize(256)
            .expireAfterAccess(10, TimeUnit.MINUTES)
            .removalListener((RemovalNotification<String, FlightClient> notification) -> {
                FlightClient client = notification.getValue();
                if (client != null) {
                    try {
                        client.close();
                    } catch (InterruptedException e) {
                        LOG.warn("[ARROW] Interrupted while closing client", e);
                        Thread.currentThread().interrupt();
                    } catch (Exception e) {
                        LOG.warn("[ARROW] Error closing client", e);
                    }
                }
            })
            .build();

    private static final ExecutorService EXECUTOR = ThreadPoolManager
            .newDaemonCacheThreadPool(Config.arrow_max_service_task_threads_num, "arrow-flight-executor", true);

    public ArrowFlightSqlServiceImpl(final ArrowFlightSqlSessionManager sessionManager, final Location feEndpoint) {
        this(sessionManager, feEndpoint, null);
    }

    /**
     * @param tlsConfig the TLS settings of this FE's Arrow Flight SQL server, null if it doesn't use TLS. They apply to
     *                  the connections to other FEs, not to the ones to a BE.
     */
    public ArrowFlightSqlServiceImpl(final ArrowFlightSqlSessionManager sessionManager, final Location feEndpoint,
                                     final ArrowFlightSqlTlsConfig tlsConfig) {
        this.sessionManager = sessionManager;
        this.tlsConfig = tlsConfig;
        this.ticketManager = createTicketManager(feEndpoint);
        this.sqlInfoBuilder = new SqlInfoBuilder();
        this.sqlInfoBuilder.withFlightSqlServerName("StarRocks")
                .withFlightSqlServerVersion("1.0.0")
                .withFlightSqlServerArrowVersion("18.0.0")
                .withFlightSqlServerReadOnly(false)
                .withSqlIdentifierQuoteChar("`")
                .withSqlDdlCatalog(true)
                .withSqlDdlSchema(false).withSqlDdlTable(false)
                .withSqlIdentifierCase(FlightSql.SqlSupportedCaseSensitivity.SQL_CASE_SENSITIVITY_CASE_INSENSITIVE)
                .withSqlQuotedIdentifierCase(FlightSql.SqlSupportedCaseSensitivity.SQL_CASE_SENSITIVITY_CASE_INSENSITIVE);
    }

    public static void submitTask(Runnable task) {
        EXECUTOR.submit(task);
    }

    @Override
    public void close() throws Exception {
        clientCache.invalidateAll();
        AutoCloseables.close(rootAllocator);
    }

    /**
     * Since Arrow Flight SQL V17.0.0, the client will send a closeSession RPC to the server.
     * - JDBC: The connection URL includes `?catalog=xxx` and call Connection::close().
     * - ADBC: Connection::close().
     * - Native Java FlightSqlClient: FlightSqlClient::closeSession().
     */
    @Override
    public void closeSession(CloseSessionRequest request, CallContext context, StreamListener<CloseSessionResult> listener) {
        String token = context.peerIdentity();

        // When proxy is enabled and token is from another FE, forward the request
        if (isProxyEnabled() && !sessionManager.isLocalToken(token)) {
            forwardCloseSessionToRemoteFE(token, listener);
            return;
        }

        ArrowFlightSqlConnectContext ctx = sessionManager.validateAndGetConnectContext(token);
        ctx.kill(true, "Close Arrow Flight SQL session via RPC request");
        sessionManager.closeSession(ctx.getArrowFlightSqlToken());

        CloseSessionResult result = new CloseSessionResult(CloseSessionResult.Status.CLOSED);
        listener.onNext(result);
        listener.onCompleted();
    }

    /**
     * Create a prepared statement.// TODO: Note that, we only support the statement without parameters.
     *
     * <p> JDBC and ADBC always use prepared statements to execute queries, even if the simple Statement::execute() is called.
     * The RPC sequence for Statement::execute() is:
     * createPreparedStatement -> getFlightInfoPreparedStatement-> getStreamStatement.
     * The RPC for Statement::close() is closePreparedStatement.
     *
     * <p> For a single connection, multiple prepared statements may be created.
     * When executing a query with a cursor, if the query is identical to the previous one, the existing preparedStmtId is reused
     * instead of creating a new one via createPreparedStatement. Specifically:
     * - If the current query is identical to the previous one, the RPC sequence for Statement::execute() is:
     * getFlightInfoPreparedStatement -> getStreamStatement.
     * - Otherwise, the RPC sequence for Statement::execute() is:
     * closePreparedStatement(prevPreparedStmtId) -> createPreparedStatement->getFlightInfoPreparedStatement->getStreamStatement.
     */
    @Override
    public void createPreparedStatement(FlightSql.ActionCreatePreparedStatementRequest request, CallContext context,
                                        StreamListener<Result> listener) {
        EXECUTOR.submit(() -> {
            try {
                String token = context.peerIdentity();

                // When proxy is enabled and token is from another FE, forward the request
                if (isProxyEnabled() && !sessionManager.isLocalToken(token)) {
                    forwardActionToRemoteFE(token, FlightSqlUtils.FLIGHT_SQL_CREATE_PREPARED_STATEMENT.getType(),
                            request, listener);
                    return;
                }

                ArrowFlightSqlConnectContext ctx = sessionManager.validateAndGetConnectContext(token);

                String preparedStmtId = ctx.addPreparedStatement(request.getQuery());

                // Try to plan the query to get the real schema for the prepared statement.
                // This is important because clients (JDBC, ADBC) use the schema returned here
                // to determine column names and types. Without this, a placeholder schema with
                // a single column named "r" would be returned, which is incorrect.
                Schema schema = buildSchemaFromQuery(ctx, request.getQuery());

                FlightSql.ActionCreatePreparedStatementResult result =
                        FlightSql.ActionCreatePreparedStatementResult.newBuilder()
                                .setPreparedStatementHandle(ByteString.copyFromUtf8(preparedStmtId))
                                .setDatasetSchema(ByteString.copyFrom(serializeMetadata(schema)))
                                .setParameterSchema(ByteString.copyFrom(serializeMetadata(new Schema(Collections.emptyList()))))
                                .build();
                listener.onNext(new Result(Any.pack(result).toByteArray()));
                listener.onCompleted();
            } catch (Exception e) {
                listener.onError(
                        CallStatus.INTERNAL.withDescription("createPreparedStatement error: " + e.getMessage()).withCause(e)
                                .toRuntimeException());
            } catch (Throwable e) {
                listener.onError(
                        CallStatus.INTERNAL.withDescription("createPreparedStatement unexpected error: " + e.getMessage())
                                .withCause(e).toRuntimeException());

            }
        });
    }

    @Override
    public void closePreparedStatement(FlightSql.ActionClosePreparedStatementRequest request, CallContext context,
                                       StreamListener<Result> listener) {
        String token = context.peerIdentity();

        // When proxy is enabled and token is from another FE, forward the request
        if (isProxyEnabled() && !sessionManager.isLocalToken(token)) {
            EXECUTOR.submit(() -> {
                forwardActionToRemoteFE(token, FlightSqlUtils.FLIGHT_SQL_CLOSE_PREPARED_STATEMENT.getType(),
                        request, listener);
            });
            return;
        }

        ArrowFlightSqlConnectContext ctx = sessionManager.validateAndGetConnectContext(token);

        String preparedStmtId = request.getPreparedStatementHandle().toStringUtf8();
        ctx.removePreparedStatement(preparedStmtId);

        EXECUTOR.submit(listener::onCompleted);
    }

    /**
     * Execute a prepared statement query and return the endpoint of the result stream.
     *
     * <p> When proxy is enabled and the token is from another FE, the request is forwarded
     * to the FE that issued the token, since the prepared statement state exists only on that FE.
     */
    @Override
    public FlightInfo getFlightInfoPreparedStatement(FlightSql.CommandPreparedStatementQuery command, CallContext context,
                                                     FlightDescriptor descriptor) {
        String token = context.peerIdentity();

        // When proxy is enabled and token is from another FE, forward the request
        // The prepared statement state exists only on the FE that created it
        if (isProxyEnabled() && !sessionManager.isLocalToken(token)) {
            return forwardGetFlightInfoToRemoteFE(token, command);
        }

        ArrowFlightSqlConnectContext ctx = sessionManager.validateAndGetConnectContext(token);
        String database = context.getMiddleware(FlightConstants.HEADER_KEY).headers().get("database");
        if (!StringUtils.isEmpty(database)) {
            ctx.setDatabase(database);
        }

        String preparedStmtId = command.getPreparedStatementHandle().toStringUtf8();
        String query = ctx.getPreparedStatement(preparedStmtId);
        if (query == null) {
            throw CallStatus.INVALID_ARGUMENT.withDescription("Prepared statement not found: " + preparedStmtId)
                    .toRuntimeException();
        }

        return getFlightInfoFromQuery(ctx, descriptor, query);
    }

    /**
     * Execute the normal statement and return the endpoint of the result stream.
     *
     * <p> Planner and coordinator will be executed in this method.
     *
     * <p> This is for the native Arrow Flight Client, such as FlightSqlClient in Java.
     * The RPC sequence is getFlightInfoStatement -> getStreamStatement.
     *
     * <p> When proxy is enabled and the token is from another FE, the request is forwarded
     * to the FE that issued the token.
     */
    @Override
    public FlightInfo getFlightInfoStatement(FlightSql.CommandStatementQuery command, CallContext context,
                                             FlightDescriptor descriptor) {
        String token = context.peerIdentity();

        // When proxy is enabled and token is from another FE, forward the request
        if (isProxyEnabled() && !sessionManager.isLocalToken(token)) {
            return forwardGetFlightInfoToRemoteFE(token, command);
        }

        ArrowFlightSqlConnectContext ctx = sessionManager.validateAndGetConnectContext(token);
        String query = command.getQuery();
        return getFlightInfoFromQuery(ctx, descriptor, query);
    }

    @Override
    public void getStreamStatement(FlightSql.TicketStatementQuery ticket, CallContext context, ServerStreamListener listener) {
        String token = context.peerIdentity();
        getStreamResult(ticket.getStatementHandle().toStringUtf8(), token, listener);
    }

    @Override
    public void getStreamPreparedStatement(FlightSql.CommandPreparedStatementQuery command, CallContext context,
                                           ServerStreamListener listener) {
        String token = context.peerIdentity();
        getStreamResult(command.getPreparedStatementHandle().toStringUtf8(), token, listener);
    }

    /**
     * When the JDBC URL contains `?catalog=<catalog_name>`, this method will be called.
     */
    @Override
    public void setSessionOptions(SetSessionOptionsRequest request, CallContext context,
                                  StreamListener<SetSessionOptionsResult> listener) {
        EXECUTOR.submit(() -> {
            String token = context.peerIdentity();

            // When proxy is enabled and token is from another FE, forward the request
            if (isProxyEnabled() && !sessionManager.isLocalToken(token)) {
                forwardSetSessionOptionsToRemoteFE(token, request, listener);
                return;
            }

            Map<String, SetSessionOptionsResult.Error> errors = Maps.newHashMap();
            request.getSessionOptions().forEach((key, value) -> {
                // Only support set `catalog` for now.
                if (!key.equalsIgnoreCase("catalog")) {
                    errors.put(key, new SetSessionOptionsResult.Error(SetSessionOptionsResult.ErrorValue.INVALID_NAME));
                } else {
                    ArrowFlightSqlConnectContext ctx = sessionManager.validateAndGetConnectContext(token);
                    String catalog = value.acceptVisitor(new NoOpSessionOptionValueVisitor<>() {
                        @Override
                        public String visit(String value) {
                            return value;
                        }
                    });
                    if (catalog == null) {
                        errors.put(key, new SetSessionOptionsResult.Error(SetSessionOptionsResult.ErrorValue.INVALID_VALUE));
                    } else {
                        try {
                            ctx.changeCatalog(catalog);
                        } catch (DdlException e) {
                            LOG.warn("[ARROW] Failed to change catalog to {} [queryID={}]",
                                    catalog, DebugUtil.printId(ctx.getExecutionId()), e);
                            errors.put(key, new SetSessionOptionsResult.Error(SetSessionOptionsResult.ErrorValue.INVALID_VALUE));
                        }
                    }
                }
            });

            listener.onNext(new SetSessionOptionsResult(errors));
            listener.onCompleted();
        });
    }

    /**
     * When creating connection in ADBC, getFlightInfoSqlInfo and getStreamSqlInfo will be called.
     * When creating connection in JDBC, they will not be called.
     */
    @Override
    public FlightInfo getFlightInfoSqlInfo(FlightSql.CommandGetSqlInfo command, CallContext context,
                                           FlightDescriptor descriptor) {
        return buildFlightInfoFromFE(command, descriptor, Schemas.GET_SQL_INFO_SCHEMA, context);
    }

    @Override
    public void getStreamSqlInfo(FlightSql.CommandGetSqlInfo command, CallContext context, ServerStreamListener listener) {
        sqlInfoBuilder.send(command.getInfoList(), listener);
    }

    @Override
    public FlightInfo getFlightInfoTypeInfo(FlightSql.CommandGetXdbcTypeInfo command, CallContext context,
                                            FlightDescriptor descriptor) {
        return buildFlightInfoFromFE(command, descriptor, Schemas.GET_TYPE_INFO_SCHEMA, context);
    }

    @Override
    public FlightInfo getFlightInfoCatalogs(FlightSql.CommandGetCatalogs command, CallContext context,
                                            FlightDescriptor descriptor) {
        return buildFlightInfoFromFE(command, descriptor, Schemas.GET_CATALOGS_SCHEMA, context);
    }

    @Override
    public FlightInfo getFlightInfoSchemas(FlightSql.CommandGetDbSchemas command, CallContext context,
                                           FlightDescriptor descriptor) {
        return buildFlightInfoFromFE(command, descriptor, Schemas.GET_SCHEMAS_SCHEMA, context);
    }

    @Override
    public FlightInfo getFlightInfoTables(FlightSql.CommandGetTables command, CallContext context, FlightDescriptor descriptor) {
        Schema schemaToUse = Schemas.GET_TABLES_SCHEMA;
        if (!command.getIncludeSchema()) {
            schemaToUse = Schemas.GET_TABLES_SCHEMA_NO_SCHEMA;
        }
        return buildFlightInfoFromFE(command, descriptor, schemaToUse, context);
    }

    @Override
    public FlightInfo getFlightInfoTableTypes(FlightSql.CommandGetTableTypes command, CallContext context,
                                              FlightDescriptor descriptor) {
        return buildFlightInfoFromFE(command, descriptor, Schemas.GET_TABLE_TYPES_SCHEMA, context);
    }

    @Override
    public FlightInfo getFlightInfoExportedKeys(FlightSql.CommandGetExportedKeys command, CallContext context,
                                                FlightDescriptor descriptor) {
        return buildFlightInfoFromFE(command, descriptor, Schemas.GET_EXPORTED_KEYS_SCHEMA, context);
    }

    @Override
    public FlightInfo getFlightInfoImportedKeys(FlightSql.CommandGetImportedKeys command, CallContext context,
                                                FlightDescriptor descriptor) {
        return buildFlightInfoFromFE(command, descriptor, Schemas.GET_IMPORTED_KEYS_SCHEMA, context);
    }

    @Override
    public FlightInfo getFlightInfoCrossReference(FlightSql.CommandGetCrossReference command, CallContext context,
                                                  FlightDescriptor descriptor) {
        return buildFlightInfoFromFE(command, descriptor, Schemas.GET_CROSS_REFERENCE_SCHEMA, context);
    }

    @Override
    public FlightInfo getFlightInfoPrimaryKeys(FlightSql.CommandGetPrimaryKeys command, CallContext context,
                                               FlightDescriptor descriptor) {
        return buildFlightInfoFromFE(command, descriptor, Schemas.GET_PRIMARY_KEYS_SCHEMA, context);
    }

    @Override
    public SchemaResult getSchemaStatement(FlightSql.CommandStatementQuery command, CallContext context,
                                           FlightDescriptor descriptor) {
        // Only semantic analysis is needed to derive the result schema, which any FE can do locally from its
        // catalog metadata. Unlike prepared statements, a raw statement query carries no FE-pinned state, so
        // there is no need to forward to the issuing FE even when proxy is enabled.
        ArrowFlightSqlConnectContext ctx = sessionManager.validateAndGetConnectContext(context.peerIdentity());
        Schema schema = buildSchemaFromQuery(ctx, command.getQuery());
        return new SchemaResult(schema);
    }

    @Override
    public Runnable acceptPutStatement(FlightSql.CommandStatementUpdate command, CallContext context, FlightStream flightStream,
                                       StreamListener<PutResult> listener) {
        throw CallStatus.UNIMPLEMENTED.withDescription("acceptPutStatement unimplemented").toRuntimeException();
    }

    @Override
    public Runnable acceptPutPreparedStatementUpdate(FlightSql.CommandPreparedStatementUpdate command, CallContext context,
                                                     FlightStream flightStream, StreamListener<PutResult> listener) {
        throw CallStatus.UNIMPLEMENTED.withDescription("acceptPutPreparedStatementUpdate unimplemented").toRuntimeException();
    }

    @Override
    public Runnable acceptPutPreparedStatementQuery(FlightSql.CommandPreparedStatementQuery commandPreparedStatementQuery,
                                                    CallContext context, FlightStream flightStream,
                                                    StreamListener<PutResult> listener) {
        throw CallStatus.UNIMPLEMENTED.withDescription("acceptPutPreparedStatementQuery unimplemented").toRuntimeException();
    }

    @Override
    public void getStreamTypeInfo(FlightSql.CommandGetXdbcTypeInfo command, CallContext context, ServerStreamListener listener) {
        streamMetadata(context, listener, (ctx, allocator) -> ArrowFlightSqlMetadataHandler.buildTypeInfo(command, allocator));
    }

    @Override
    public void getStreamCatalogs(CallContext context, ServerStreamListener listener) {
        streamMetadata(context, listener, (ctx, allocator) -> ArrowFlightSqlMetadataHandler.buildCatalogs(allocator));
    }

    @Override
    public void getStreamSchemas(FlightSql.CommandGetDbSchemas command, CallContext context, ServerStreamListener listener) {
        streamMetadata(context, listener,
                (ctx, allocator) -> ArrowFlightSqlMetadataHandler.buildSchemas(command, allocator, ctx));
    }

    @Override
    public void getStreamTables(FlightSql.CommandGetTables command, CallContext context, ServerStreamListener listener) {
        streamMetadata(context, listener,
                (ctx, allocator) -> ArrowFlightSqlMetadataHandler.buildTables(command, allocator, ctx));
    }

    @Override
    public void getStreamTableTypes(CallContext context, ServerStreamListener listener) {
        streamMetadata(context, listener, (ctx, allocator) -> ArrowFlightSqlMetadataHandler.buildTableTypes(allocator));
    }

    @Override
    public void getStreamPrimaryKeys(FlightSql.CommandGetPrimaryKeys command, CallContext context,
                                     ServerStreamListener listener) {
        streamMetadata(context, listener,
                (ctx, allocator) -> ArrowFlightSqlMetadataHandler.buildPrimaryKeys(command, allocator, ctx));
    }

    @Override
    public void getStreamExportedKeys(FlightSql.CommandGetExportedKeys command, CallContext context,
                                      ServerStreamListener listener) {
        streamMetadata(context, listener, (ctx, allocator) -> ArrowFlightSqlMetadataHandler.buildExportedKeys(allocator));
    }

    @Override
    public void getStreamImportedKeys(FlightSql.CommandGetImportedKeys command, CallContext context,
                                      ServerStreamListener listener) {
        streamMetadata(context, listener, (ctx, allocator) -> ArrowFlightSqlMetadataHandler.buildImportedKeys(allocator));
    }

    @Override
    public void getStreamCrossReference(FlightSql.CommandGetCrossReference command, CallContext context,
                                        ServerStreamListener listener) {
        streamMetadata(context, listener, (ctx, allocator) -> ArrowFlightSqlMetadataHandler.buildCrossReference(allocator));
    }

    @Override
    public void listFlights(CallContext context, Criteria criteria, StreamListener<FlightInfo> listener) {
        // StarRocks does not expose a discoverable list of flights; metadata and statement flights are obtained
        // through the dedicated getFlightInfo* commands. Return an empty list rather than failing the call so
        // clients that probe listFlights on connect can proceed.
        listener.onCompleted();
    }

    /**
     * Build a metadata result locally from the FE's in-memory catalog state and stream it to the client.
     *
     * <p>The handler emits a single {@link VectorSchemaRoot} conforming to the matching
     * {@code Schemas.GET_*_SCHEMA}. This service owns that root and closes it once streaming finishes.
     * The {@link ConnectContext} is bound to the current thread for the duration of the build so metadata
     * lookups that consult the thread-local context (e.g. external connectors, authorization) work correctly.
     */
    private void streamMetadata(CallContext context, ServerStreamListener listener,
                                java.util.function.BiFunction<ArrowFlightSqlConnectContext,
                                        BufferAllocator, VectorSchemaRoot> builder) {
        ArrowFlightSqlConnectContext ctx = sessionManager.validateAndGetConnectContext(context.peerIdentity());
        VectorSchemaRoot root = null;
        try (var scope = ctx.bindScope()) {
            root = builder.apply(ctx, rootAllocator);
            listener.start(root);
            listener.putNext();
            listener.completed();
        } catch (Exception e) {
            LOG.warn("[ARROW] Failed to stream metadata", e);
            listener.error(CallStatus.INTERNAL
                    .withDescription("Failed to stream metadata: " + e.getMessage())
                    .withCause(e)
                    .toRuntimeException());
        } finally {
            if (root != null) {
                root.close();
            }
        }
    }

    protected static ByteBuffer serializeMetadata(final Schema schema) {
        final ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        try {
            // Convert to Arrow IPC format.
            MessageSerializer.serialize(new WriteChannel(Channels.newChannel(outputStream)), schema);
            return ByteBuffer.wrap(outputStream.toByteArray());
        } catch (final IOException e) {
            throw new RuntimeException("Failed to serialize schema", e);
        }
    }

    private void getStreamResult(String ticketString, String bearerToken, ServerStreamListener listener) {
        ArrowFlightSqlTicketManager.ParsedTicket parsedTicket = ticketManager.parseTicket(ticketString);

        switch (parsedTicket.getType()) {
            case FE_LOCAL:
                // Use bearer token from auth header for session lookup
                getStreamResultFromFE(bearerToken, parsedTicket.getQueryId(), listener);
                break;
            case FE_PROXY:
                getStreamResultFromRemoteFE(parsedTicket, bearerToken, listener);
                break;
            case BE_PROXY:
                getStreamResultFromBE(parsedTicket, listener);
                break;
            default:
                throw CallStatus.INVALID_ARGUMENT.withDescription(
                        "Unknown ticket type: " + parsedTicket.getType()).toRuntimeException();
        }
    }

    /**
     * Proxies the result stream from a remote BE to the client.
     *
     * <p>The queryId in the ticket serves as a validation token between FE, BE, and client,
     * since it's a random UUID that was generated during query execution. This allows the BE
     * to validate that the request is legitimate without requiring a separate bearer token.
     */
    private void getStreamResultFromBE(ArrowFlightSqlTicketManager.ParsedTicket ticket,
                                        ServerStreamListener listener) {
        ByteString ticketHandle = ticketManager.buildBETicket(ticket.getQueryId(), ticket.getFragmentInstanceId());
        // bearerToken is null for BE connections because the queryId in the ticket serves as the validation token
        getStreamResultFromRemoteNode(ticket.getHost(), ticket.getPort(), ticketHandle, null, "BE", listener);
    }

    private void getStreamResultFromRemoteFE(ArrowFlightSqlTicketManager.ParsedTicket ticket,
                                              String bearerToken,
                                              ServerStreamListener listener) {
        // Check if this is the local FE - if so, handle locally to avoid unnecessary network hop
        if (ticketManager.isLocalFE(ticket)) {
            getStreamResultFromFE(bearerToken, ticket.getQueryId(), listener);
            return;
        }

        String uuid = extractUuidFromToken(bearerToken);
        ByteString ticketHandle = ByteString.copyFromUtf8(uuid + "|" + ticket.getQueryId());
        getStreamResultFromRemoteNode(ticket.getHost(), ticket.getPort(), ticketHandle, bearerToken, "FE", listener);
    }

    private void getStreamResultFromRemoteNode(String host, int port,
                                                ByteString ticketHandle,
                                                String bearerToken,
                                                String targetType,
                                                ServerStreamListener listener) {
        FlightStream stream = null;
        // The TLS settings of the FE cover the Arrow Flight servers of the FEs, not the one of a BE
        boolean peerIsFe = "FE".equals(targetType);

        try {
            FlightClient client = getOrCreateClient(host, port, peerIsFe);
            FlightSql.TicketStatementQuery ticketStatement = FlightSql.TicketStatementQuery.newBuilder()
                    .setStatementHandle(ticketHandle)
                    .build();
            Ticket ticket = new Ticket(Any.pack(ticketStatement).toByteArray());

            stream = getStreamWithRetry(client, ticket, host, port, bearerToken, peerIsFe);
            final FlightStream streamToCancel = stream;

            listener.setOnCancelHandler(() -> {
                try {
                    streamToCancel.cancel("Client cancelled request", null);
                } catch (Exception e) {
                    LOG.warn("[ARROW] Error cancelling {} stream", targetType, e);
                }
            });

            VectorSchemaRoot root = stream.getRoot();
            listener.start(root);
            while (stream.next()) {
                listener.putNext();
            }
            listener.completed();
        } catch (Exception e) {
            LOG.warn("[ARROW] Error proxying result from {} {}:{}", targetType, host, port, e);

            if (stream != null) {
                try {
                    stream.cancel("Error during streaming", e);
                } catch (Exception cancelStreamEx) {
                    LOG.warn("[ARROW] Error cancelling {} stream", targetType, cancelStreamEx);
                }
            }

            listener.error(CallStatus.INTERNAL
                    .withDescription("Failed to proxy result from " + targetType + ": " + e.getMessage())
                    .toRuntimeException());
        } finally {
            try {
                if (stream != null) {
                    stream.close();
                }
            } catch (Exception e) {
                LOG.warn("[ARROW] Error closing {} stream", targetType, e);
            }
        }
    }

    @VisibleForTesting
    FlightClient getOrCreateClient(String host, int port, boolean peerIsFe) throws Exception {
        return clientCache.get(clientKey(host, port, peerIsFe), () -> createClient(host, port, peerIsFe));
    }

    // TLS covers the Arrow Flight servers of the FEs. The one of a BE is plaintext.
    private boolean usesTls(boolean peerIsFe) {
        return peerIsFe && tlsConfig != null;
    }

    // A client over TLS and a plaintext one never share a key, so the client made for one kind of node is not used for
    // the other, also when a ticket names an FE where a BE is expected or the other way around
    @VisibleForTesting
    String clientKey(String host, int port, boolean peerIsFe) {
        return (usesTls(peerIsFe) ? "tls:" : "") + host + ":" + port;
    }

    @VisibleForTesting
    FlightClient createClient(String host, int port, boolean peerIsFe) throws SSLException {
        return newClient(rootAllocator, host, port, usesTls(peerIsFe) ? tlsConfig : null);
    }

    /**
     * Opens a connection to the Arrow Flight server of another node, plaintext if tls is null and over TLS otherwise.
     * Over TLS, the server's certificate is verified against the CA certificates, or the default trust store of the JVM
     * if there are none, and if client authentication is required this FE presents its own certificate.
     */
    static FlightClient newClient(BufferAllocator allocator, String host, int port, ArrowFlightSqlTlsConfig tls)
            throws SSLException {
        // FlightClient.Builder resolves the host once and pins the channel to that IP, so a node that came back
        // on a new IP stayed unreachable through its cached client. A channel built from the host name lets gRPC
        // resolve it again when it reconnects. Message limits match what FlightClient.Builder sets.
        NettyChannelBuilder channelBuilder = NettyChannelBuilder.forAddress(host, port)
                .maxInboundMessageSize(Integer.MAX_VALUE)
                .maxInboundMetadataSize(Integer.MAX_VALUE);
        if (tls == null) {
            channelBuilder.usePlaintext();
        } else {
            channelBuilder.useTransportSecurity();
            SslContextBuilder sslBuilder = GrpcSslContexts.forClient();
            if (tls.getCaCertPem() != null) {
                sslBuilder.trustManager(new ByteArrayInputStream(tls.getCaCertPem()));
            }
            if (tls.isRequireClientAuth()) {
                sslBuilder.keyManager(new ByteArrayInputStream(tls.getCertPem()),
                        new ByteArrayInputStream(tls.getKeyPem()));
            }
            channelBuilder.sslContext(sslBuilder.build());
        }
        ManagedChannel channel = channelBuilder.build();
        try {
            return FlightGrpcUtils.createFlightClient(allocator, channel);
        } catch (RuntimeException | Error e) {
            channel.shutdownNow();
            throw e;
        }
    }

    private FlightStream getStreamWithRetry(FlightClient client, Ticket ticket, String host, int port,
                                            String bearerToken, boolean peerIsFe) throws Exception {
        try {
            if (bearerToken != null) {
                CredentialCallOption authOption = new CredentialCallOption(new BearerCredentialWriter(bearerToken));
                return client.getStream(ticket, authOption);
            }
            return client.getStream(ticket);
        } catch (Exception e) {
            LOG.warn("[ARROW] Failed to get stream from {}:{}, retrying with new client", host, port, e);

            removeFailedClient(clientKey(host, port, peerIsFe), client);
            FlightClient freshClient = getOrCreateClient(host, port, peerIsFe);
            if (bearerToken != null) {
                CredentialCallOption authOption = new CredentialCallOption(new BearerCredentialWriter(bearerToken));
                return freshClient.getStream(ticket, authOption);
            }
            return freshClient.getStream(ticket);
        }
    }

    /**
     * Run a call on the cached client of a remote FE. If no connection to the FE could be established, replace the
     * cached client and run the call once more. The channel of the cached client connects again by itself, but only
     * after a backoff, and calls on it fail until then. A new client connects at once.
     *
     * <p>Only connection failures are retried. The request never reached the FE then, so the retry cannot execute a
     * statement twice.
     */
    private <T> T callRemoteFEWithRetry(String feHost, int fePort, Function<FlightClient, T> call) throws Exception {
        String nodeKey = clientKey(feHost, fePort, true);
        FlightClient client = getOrCreateClient(feHost, fePort, true);
        try {
            return call.apply(client);
        } catch (Exception e) {
            if (!isConnectFailure(e)) {
                throw e;
            }
            LOG.warn("[ARROW] Failed to connect to remote FE {}:{}, retrying with new client", feHost, fePort, e);

            removeFailedClient(nodeKey, client);
            return call.apply(getOrCreateClient(feHost, fePort, true));
        }
    }

    /**
     * Remove a client from the cache after a call on it failed. The entry is removed only while it still holds that
     * client, so that concurrent callers share one replacement instead of closing each other's.
     */
    private void removeFailedClient(String key, FlightClient client) {
        clientCache.asMap().remove(key, client);
    }

    private static boolean isConnectFailure(Throwable e) {
        return ExceptionUtils.getThrowableList(e).stream().anyMatch(t -> t instanceof ConnectException
                || t instanceof NoRouteToHostException
                || t instanceof UnknownHostException);
    }

    private void getStreamResultFromFE(String token, String queryId, ServerStreamListener listener) {
        ArrowFlightSqlConnectContext ctx = sessionManager.validateAndGetConnectContext(token);
        VectorSchemaRoot vectorSchemaRoot = ctx.getResult(queryId);
        if (vectorSchemaRoot == null) {
            throw CallStatus.NOT_FOUND.withDescription("cannot find result of the query [" + queryId + "]").toRuntimeException();
        }

        listener.setOnCancelHandler(ctx::cancelQuery);

        listener.start(vectorSchemaRoot);
        listener.putNext();
        listener.completed();
        ctx.removeResult(queryId);
    }

    /**
     * Forward a getFlightInfo request to the FE that issued the token.
     * Used when proxy is enabled and a request arrives at a different FE than the one that authenticated the client.
     *
     * @param token The bearer token containing the FE host
     * @param command The protobuf command to forward (e.g., CommandStatementQuery, CommandPreparedStatementQuery)
     */
    private FlightInfo forwardGetFlightInfoToRemoteFE(String token, Message command) {
        String feHost = ArrowFlightSqlSessionManager.extractFeHost(token);
        if (feHost == null) {
            throw CallStatus.INVALID_ARGUMENT
                    .withDescription("Invalid token format: cannot extract FE host from token")
                    .toRuntimeException();
        }

        int fePort = Config.arrow_flight_port;
        try {
            FlightDescriptor descriptor = FlightDescriptor.command(Any.pack(command).toByteArray());
            CredentialCallOption authOption = new CredentialCallOption(new BearerCredentialWriter(token));

            FlightInfo remoteInfo = callRemoteFEWithRetry(feHost, fePort, client -> client.getInfo(descriptor, authOption));
            LOG.info("[ARROW] Forwarded getFlightInfo to remote FE {}:{}", feHost, fePort);
            return remoteInfo;

        } catch (Exception e) {
            LOG.warn("[ARROW] Failed to forward getFlightInfo to remote FE {}:{}", feHost, fePort, e);
            throw CallStatus.UNAVAILABLE
                    .withDescription("Failed to forward request to FE " + feHost + ": " + e.getMessage())
                    .withCause(e)
                    .toRuntimeException();
        }
    }

    /**
     * Forward an action to the FE that issued the token.
     *
     * <p>The {@code actionType} is the Flight SQL action-type string that the remote FE's {@code doAction} dispatcher
     * matches on (e.g. {@code "CreatePreparedStatement"}), NOT the protobuf message name. It is supplied by the caller,
     * which statically knows which action it is issuing.
     *
     * @param token The bearer token containing the FE host
     * @param actionType The Flight SQL action-type string (see {@link FlightSqlUtils})
     * @param request The protobuf action request to forward
     * @param listener The listener to receive results
     */
    private void forwardActionToRemoteFE(String token, String actionType, Message request,
                                         StreamListener<Result> listener) {
        String feHost = ArrowFlightSqlSessionManager.extractFeHost(token);
        if (feHost == null) {
            listener.onError(CallStatus.INVALID_ARGUMENT
                    .withDescription("Invalid token format: cannot extract FE host from token")
                    .toRuntimeException());
            return;
        }

        int fePort = Config.arrow_flight_port;
        try {
            CredentialCallOption authOption = new CredentialCallOption(new BearerCredentialWriter(token));

            Action action = new Action(actionType, Any.pack(request).toByteArray());

            // doAction() reports a connection failure when its iterator is read, not when it is called, so read the
            // results inside the retried call.
            List<Result> results = callRemoteFEWithRetry(feHost, fePort,
                    client -> Lists.newArrayList(client.doAction(action, authOption)));
            for (Result result : results) {
                listener.onNext(result);
            }
            listener.onCompleted();

            LOG.info("[ARROW] Forwarded action {} to remote FE {}:{}", actionType, feHost, fePort);

        } catch (Exception e) {
            LOG.warn("[ARROW] Failed to forward action to remote FE {}:{}", feHost, fePort, e);
            listener.onError(CallStatus.UNAVAILABLE
                    .withDescription("Failed to forward action to FE " + feHost + ": " + e.getMessage())
                    .withCause(e)
                    .toRuntimeException());
        }
    }

    /**
     * Forward a setSessionOptions request to the FE that issued the token.
     */
    private void forwardSetSessionOptionsToRemoteFE(String token, SetSessionOptionsRequest request,
                                                     StreamListener<SetSessionOptionsResult> listener) {
        String feHost = ArrowFlightSqlSessionManager.extractFeHost(token);
        if (feHost == null) {
            listener.onError(CallStatus.INVALID_ARGUMENT
                    .withDescription("Invalid token format: cannot extract FE host from token")
                    .toRuntimeException());
            return;
        }

        int fePort = Config.arrow_flight_port;
        try {
            CredentialCallOption authOption = new CredentialCallOption(new BearerCredentialWriter(token));

            SetSessionOptionsResult result = callRemoteFEWithRetry(feHost, fePort,
                    client -> client.setSessionOptions(request, authOption));
            listener.onNext(result);
            listener.onCompleted();

            LOG.info("[ARROW] Forwarded setSessionOptions to remote FE {}:{}", feHost, fePort);

        } catch (Exception e) {
            LOG.warn("[ARROW] Failed to forward setSessionOptions to remote FE {}:{}", feHost, fePort, e);
            listener.onError(CallStatus.UNAVAILABLE
                    .withDescription("Failed to forward setSessionOptions to FE " + feHost + ": " + e.getMessage())
                    .withCause(e)
                    .toRuntimeException());
        }
    }

    /**
     * Forward a closeSession request to the FE that issued the token.
     */
    private void forwardCloseSessionToRemoteFE(String token, StreamListener<CloseSessionResult> listener) {
        String feHost = ArrowFlightSqlSessionManager.extractFeHost(token);
        if (feHost == null) {
            listener.onError(CallStatus.INVALID_ARGUMENT
                    .withDescription("Invalid token format: cannot extract FE host from token")
                    .toRuntimeException());
            return;
        }

        int fePort = Config.arrow_flight_port;
        try {
            CredentialCallOption authOption = new CredentialCallOption(new BearerCredentialWriter(token));

            CloseSessionResult result = callRemoteFEWithRetry(feHost, fePort,
                    client -> client.closeSession(new CloseSessionRequest(), authOption));
            listener.onNext(result);
            listener.onCompleted();

            LOG.info("[ARROW] Forwarded closeSession to remote FE {}:{}", feHost, fePort);

        } catch (Exception e) {
            LOG.warn("[ARROW] Failed to forward closeSession to remote FE {}:{}", feHost, fePort, e);
            listener.onError(CallStatus.UNAVAILABLE
                    .withDescription("Failed to forward closeSession to FE " + feHost + ": " + e.getMessage())
                    .withCause(e)
                    .toRuntimeException());
        }
    }

    /**
     * In ADBC, a single connection can execute multiple statements concurrently, but since ConnectContext is not thread-safe,
     * we currently cannot support this behavior.
     * Therefore, use {@link ArrowFlightSqlConnectContext#acquireRunningToken(long)} to ensure that only one statement is
     * executing at any given time on the same connection.
     * TODO: Refactor ConnectContext into ConnectContext + StatementContext to support concurrent execution of multiple
     *  statements on a single connection.
     */
    protected FlightInfo getFlightInfoFromQuery(ArrowFlightSqlConnectContext ctx, FlightDescriptor descriptor, String query) {
        try {
            ArrowFlightSqlConnectProcessor processor = new ArrowFlightSqlConnectProcessor(ctx, query);
            ArrowFlightSqlResultDescriptor result = processor.execute();

            // FE task will return FE (or proxy) as endpoint.
            if (!result.isBackendResultDescriptor()) {
                Pair<Location, ByteString> feEndpoint = getFEEndpoint(ctx);
                Location endpoint = feEndpoint.first;
                ByteString handle = feEndpoint.second;

                FlightSql.TicketStatementQuery ticketStatement =
                        FlightSql.TicketStatementQuery.newBuilder().setStatementHandle(handle).build();
                return buildFlightInfo(ticketStatement, descriptor, result.getSchema(), endpoint);
            }

            // Query task will wait until deployment to BE is finished and return BE as endpoint.
            long workerId = result.getBackendId();
            TUniqueId rootFragmentInstanceId = result.getFragmentInstanceId();
            Schema schema = result.getSchema();

            SystemInfoService clusterInfoService = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo();
            ComputeNode worker = clusterInfoService.getBackendOrComputeNode(workerId);

            Pair<Location, ByteString> beEndpoint = getBEEndpoint(ctx.getExecutionId(), worker, rootFragmentInstanceId);
            Location endpoint = beEndpoint.first;
            ByteString handle = beEndpoint.second;

            FlightSql.TicketStatementQuery ticketStatement =
                    FlightSql.TicketStatementQuery.newBuilder().setStatementHandle(handle).build();
            return buildFlightInfo(ticketStatement, descriptor, schema, endpoint);
        } catch (Exception e) {
            LOG.warn("[ARROW] failed to getFlightInfoFromQuery [queryID={}]", DebugUtil.printId(ctx.getExecutionId()), e);
            throw CallStatus.INTERNAL.withDescription(e.getMessage()).toRuntimeException();
        }
    }

    protected Pair<Location, ByteString> getFEEndpoint(ArrowFlightSqlConnectContext ctx) throws InvalidConfException {
        return ticketManager.getFEEndpoint(ctx);
    }

    private <T extends Message> FlightInfo buildFlightInfoFromFE(T request, FlightDescriptor descriptor,
                                                                 Schema schema, CallContext context) {
        String token = context.peerIdentity();

        // When proxy is enabled and token is from another FE, forward the request
        if (isProxyEnabled() && !sessionManager.isLocalToken(token)) {
            return forwardGetFlightInfoToRemoteFE(token, request);
        }

        try {
            sessionManager.validateAndGetConnectContext(token);
            Location endpoint = getFELocation();
            return buildFlightInfo(request, descriptor, schema, endpoint);
        } catch (InvalidConfException e) {
            throw CallStatus.INTERNAL.withDescription(e.getMessage()).toRuntimeException();
        }
    }

    protected <T extends Message> FlightInfo buildFlightInfo(T request, FlightDescriptor descriptor,
                                                             Schema schema, Location endpoint) {
        final Ticket ticket = new Ticket(Any.pack(request).toByteArray());
        final List<FlightEndpoint> endpoints = Collections.singletonList(new FlightEndpoint(ticket, endpoint));
        return new FlightInfo(schema, descriptor, endpoints, -1, -1);
    }

    /**
     * Analyze the query to obtain the real output schema (column names and types).
     * Only performs semantic analysis (not full planning) to avoid side effects that
     * could interfere with the subsequent query execution in getFlightInfoPreparedStatement.
     * For non-query statements or if analysis fails, a placeholder schema is returned.
     */
    private Schema buildSchemaFromQuery(ArrowFlightSqlConnectContext ctx, String query) {
        try (var scope = ctx.bindScope()) {
            List<StatementBase> stmts = com.starrocks.sql.parser.SqlParser.parse(query, ctx.getSessionVariable());
            if (stmts.isEmpty()) {
                return buildPlaceholderSchema();
            }
            StatementBase stmt = stmts.get(0);
            if (!(stmt instanceof QueryStatement)) {
                return buildPlaceholderSchema();
            }
            stmt.setOrigStmt(new OriginStatement(query));
            SecurityPolicyRewriteRule.markRelationsForRewrite(stmt);

            Analyzer.analyze(stmt, ctx);

            QueryStatement queryStmt = (QueryStatement) stmt;
            List<String> colNames = queryStmt.getQueryRelation().getColumnOutputNames();
            List<Expr> outputExprs = queryStmt.getQueryRelation().getOutputExpression();

            List<Field> arrowFields = Lists.newArrayList();
            for (int i = 0; i < colNames.size(); i++) {
                Expr expr = outputExprs.get(i);
                Field arrowField = ArrowUtils.convertToArrowType(
                        expr.getOriginType(), colNames.get(i), expr.isNullable());
                arrowFields.add(arrowField);
            }
            return new Schema(arrowFields);
        } catch (Exception e) {
            LOG.warn("[ARROW] Failed to analyze query for schema in createPreparedStatement, " +
                    "falling back to placeholder schema. query={}", query, e);
            return buildPlaceholderSchema();
        }
    }

    private static Schema buildPlaceholderSchema() {
        return new Schema(Lists.newArrayList(
                ArrowUtils.convertToArrowType(com.starrocks.type.IntegerType.INT, "result", true)));
    }

    public static Schema buildSchema(ExecPlan execPlan) {
        List<Field> arrowFields = Lists.newArrayList();

        List<String> colNames = execPlan.getColNames();
        List<Expr> outExprs = execPlan.getOutputExprs();
        for (int i = 0; i < colNames.size(); i++) {
            Expr expr = outExprs.get(i);
            Field arrowField = ArrowUtils.convertToArrowType(expr.getOriginType(), colNames.get(i), expr.isNullable());
            arrowFields.add(arrowField);
        }

        return new Schema(arrowFields);
    }

    /**
     * Factory method to create the TicketManager. Override in tests to provide custom behavior.
     */
    @VisibleForTesting
    protected ArrowFlightSqlTicketManager createTicketManager(Location feEndpoint) {
        return new ArrowFlightSqlTicketManager(feEndpoint);
    }

    protected Location getFELocation() throws InvalidConfException {
        return ticketManager.getFELocation();
    }

    protected Pair<Location, ByteString> getBEEndpoint(TUniqueId queryId, ComputeNode worker,
                                                       TUniqueId rootFragmentInstanceId)
                                                       throws InvalidConfException {
        return ticketManager.getBEEndpoint(queryId, worker, rootFragmentInstanceId);
    }

    @VisibleForTesting
    protected void addToCacheForTesting(String key, FlightClient client) {
        this.clientCache.put(key, client);
    }

    @VisibleForTesting
    protected FlightClient getClientFromCacheForTesting(String key) {
        return this.clientCache.getIfPresent(key);
    }

    /**
     * Extracts the UUID portion from a bearer token.
     * When proxy is enabled, tokens have format "FE_HOST|UUID", otherwise just "UUID".
     */
    private static String extractUuidFromToken(String token) {
        if (token == null || token.isEmpty()) {
            return token;
        }
        int lastDelimiter = token.lastIndexOf('|');
        if (lastDelimiter > 0) {
            // Token contains delimiter, extract UUID after last '|'
            return token.substring(lastDelimiter + 1);
        }
        // Token doesn't contain delimiter, return as-is
        return token;
    }

    /**
     * Check if Arrow Flight proxy is enabled. Override in tests to control behavior.
     */
    @VisibleForTesting
    protected boolean isProxyEnabled() {
        return GlobalVariable.isArrowFlightProxyEnabled();
    }
}
