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

package com.starrocks.load.pipe;

import com.starrocks.catalog.Database;
import com.starrocks.common.CloseableLock;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.Pair;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.PipeOpEntry;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.metablock.SRMetaBlockWriter;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AuthorizerStmtVisitor;
import com.starrocks.sql.ast.pipe.AlterPipeClause;
import com.starrocks.sql.ast.pipe.AlterPipeClauseRetry;
import com.starrocks.sql.ast.pipe.AlterPipePauseResume;
import com.starrocks.sql.ast.pipe.AlterPipeSetProperty;
import com.starrocks.sql.ast.pipe.AlterPipeStmt;
import com.starrocks.sql.ast.pipe.CreatePipeStmt;
import com.starrocks.sql.ast.pipe.DropPipeStmt;
import com.starrocks.sql.ast.pipe.PipeName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

public class PipeManager {

    private static final Logger LOG = LogManager.getLogger(PipeManager.class);

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    private Map<PipeId, Pipe> pipeMap = new ConcurrentHashMap<>();
    private Map<Pair<Long, String>, PipeId> nameToId = new ConcurrentHashMap<>();

    private final PipeRepo repo;
    private final FilePipeScheduleHandler fileScheduleHandler = new FilePipeScheduleHandler(this);

    public PipeManager() {
        repo = new PipeRepo(this);
    }

    public void createPipe(ConnectContext context, CreatePipeStmt stmt) throws DdlException {
        // OR REPLACE drops the existing pipe, so check DROP on it here, outside the lock (the privilege
        // check takes the pipe lock), and replace only if that same pipe, or no pipe, is still there
        boolean checkReplace = stmt.isReplace() && !context.isBypassAuthorizerCheck();
        PipeId checkedId = null;
        if (checkReplace) {
            Optional<Pipe> existing = mayGetPipe(stmt.getPipeName());
            if (existing.isPresent()) {
                checkedId = existing.get().getPipeId();
                AuthorizerStmtVisitor.checkDropPipe(context, stmt.getPipeName());
            }
        }
        try {
            lock.writeLock().lock();
            Pair<Long, String> dbIdAndName = resolvePipeNameUnlock(stmt.getPipeName());
            if (checkReplace && !Objects.equals(checkedId, nameToId.get(dbIdAndName))) {
                throw new DdlException("Pipe " + stmt.getPipeName() + " was changed concurrently, please retry");
            }
            boolean existed = nameToId.containsKey(dbIdAndName);
            if (existed) {
                if (!stmt.isIfNotExists() && !stmt.isReplace()) {
                    ErrorReport.reportSemanticException(ErrorCode.ERR_PIPE_EXISTS);
                }
                if (stmt.isIfNotExists()) {
                    return;
                } else if (stmt.isReplace()) {
                    LOG.info("Pipe {} already exist, replace it with a new one", stmt.getPipeName());
                    Pipe pipe = pipeMap.get(nameToId.get(dbIdAndName));
                    dropPipeImpl(pipe);
                }
            }

            // Add pipe
            long id = GlobalStateMgr.getCurrentState().getNextId();
            Pipe pipe = Pipe.fromStatement(id, stmt);

            PipeOpEntry opEntry = new PipeOpEntry();
            opEntry.setPipeOp(PipeOpEntry.PipeOpType.PIPE_OP_CREATE);
            opEntry.setPipeJson(pipe.toJson());
            GlobalStateMgr.getCurrentState().getEditLog().logPipeOp(opEntry, wal -> putPipe(pipe));
        } finally {
            lock.writeLock().unlock();
        }

    }

    public void dropPipe(DropPipeStmt stmt) throws DdlException {
        Pipe pipe = null;
        try {
            lock.writeLock().lock();
            Pair<Long, String> dbAndName = resolvePipeNameUnlock(stmt.getPipeName());
            PipeId pipeId = nameToId.get(dbAndName);
            if (pipeId == null) {
                if (stmt.isIfExists()) {
                    return;
                }
                ErrorReport.reportSemanticException(ErrorCode.ERR_UNKNOWN_PIPE, stmt.getPipeName());
            }
            pipe = pipeMap.get(nameToId.get(dbAndName));

            dropPipeImpl(pipe);
        } catch (Throwable e) {
            LOG.error("drop pipe {} failed", pipe, e);
            throw e;
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void dropPipeImpl(Pipe pipe) {
        pipe.suspend(false);
        pipe.getFileRunner().destroy();
        PipeOpEntry opEntry = new PipeOpEntry();
        opEntry.setPipeOp(PipeOpEntry.PipeOpType.PIPE_OP_DROP);
        opEntry.setPipeJson(pipe.toJson());
        GlobalStateMgr.getCurrentState().getEditLog().logPipeOp(opEntry, wal -> removePipe(pipe));
    }

    public void dropPipesOfDb(String dbName, long dbId) {
        try {
            lock.writeLock().lock();

            List<PipeId> removed = nameToId.entrySet().stream()
                    .filter(kv -> kv.getKey().first == dbId)
                    .map(Map.Entry::getValue)
                    .collect(Collectors.toList());
            for (PipeId id : removed) {
                Pipe pipe = pipeMap.get(id);
                if (pipe != null) {
                    dropPipeImpl(pipe);
                }
            }
            LOG.info("drop pipes in database " + dbName + ": " + removed);
        } catch (Throwable e) {
            LOG.error("drop pipes in database {}/{} failed", dbName, dbId, e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public void alterPipe(AlterPipeStmt stmt) throws DdlException {
        LOG.info("alter pipe " + stmt.toString());
        AlterPipeClause alterClause = stmt.getAlterPipeClause();
        try {
            lock.writeLock().lock();
            Pair<Long, String> dbAndName = resolvePipeNameUnlock(stmt.getPipeName());
            PipeId pipeId = nameToId.get(dbAndName);
            DdlException.requireNotNull("pipe-" + dbAndName.second, pipeId);
            Pipe pipe = pipeMap.get(pipeId);
            if (alterClause instanceof AlterPipePauseResume) {
                AlterPipePauseResume pauseResume = (AlterPipePauseResume) alterClause;
                if (pauseResume.isSuspend()) {
                    pipe.suspend(true);
                } else if (pauseResume.isResume()) {
                    pipe.resume();
                }
            } else if (alterClause instanceof AlterPipeClauseRetry) {
                AlterPipeClauseRetry retry = (AlterPipeClauseRetry) alterClause;
                pipe.getFileRunner().retry(retry);
            } else if (alterClause instanceof AlterPipeSetProperty) {
                AlterPipeSetProperty setProperty = (AlterPipeSetProperty) alterClause;
                pipe.alterProperties(setProperty.getProperties());
                LOG.info("alter pipe {} properties {}", pipe, setProperty.getProperties());
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    private Pair<Long, String> resolvePipeNameUnlock(PipeName name) {
        long dbId = GlobalStateMgr.getCurrentState().getLocalMetastore().mayGetDb(name.getDbName())
                .map(Database::getId)
                .orElseThrow(() -> ErrorReport.buildSemanticException(ErrorCode.ERR_NO_DB_ERROR));
        return Pair.create(dbId, name.getPipeName());
    }

    private Pipe getPipeByNameUnlock(PipeName name) {
        Pair<Long, String> idName = resolvePipeNameUnlock(name);
        PipeId pipeId = nameToId.get(Pair.create(idName.first, name.getPipeName()));
        if (pipeId == null) {
            return null;
        }
        return pipeMap.get(pipeId);
    }

    /** What the pipe scheduler runs each round, in this order; the same instances every time. */
    public List<PipeScheduler.Handler> getScheduleHandlers() {
        return List.of(fileScheduleHandler);
    }

    FilePipeScheduleHandler getFileScheduleHandler() {
        return fileScheduleHandler;
    }

    /** The loading loops of all file pipes: to recover, and to reset when leadership ends. */
    public List<FilePipeRunner> getFileRunners() {
        try {
            lock.readLock().lock();
            return pipeMap.values().stream().filter(pipe -> pipe.getType() == Pipe.Type.FILE)
                    .map(Pipe::getFileRunner).collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    /** The loading loops of the file pipes to poll and schedule now. */
    public List<FilePipeRunner> getRunnableFileRunners() {
        return getFileRunners().stream().filter(FilePipeRunner::isRunnable).collect(Collectors.toList());
    }

    public List<Pipe> getAllPipes() {
        try {
            lock.readLock().lock();
            return new ArrayList<>(pipeMap.values());
        } finally {
            lock.readLock().unlock();
        }
    }

    public PipeRepo getRepo() {
        return repo;
    }

    protected CloseableLock takeWriteLock() {
        return CloseableLock.lock(this.lock.writeLock());
    }

    protected CloseableLock takeReadLock() {
        return CloseableLock.lock(this.lock.readLock());
    }

    //============================== RAW CRUD ===========================================

    public List<Pipe> getAllPipesOfDb(long dbId) {
        try {
            lock.readLock().lock();
            return pipeMap.entrySet().stream()
                    .filter(x -> x.getKey().getDbId() == dbId)
                    .map(Map.Entry::getValue)
                    .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    public String getPipesOfDb(long dbId) {
        try {
            lock.readLock().lock();
            List<Pipe> pipes = pipeMap.entrySet().stream()
                    .filter(x -> x.getKey().getDbId() == dbId)
                    .map(Map.Entry::getValue)
                    .collect(Collectors.toList());
            return GsonUtils.GSON.toJson(pipes);
        } finally {
            lock.readLock().unlock();
        }
    }

    public Pipe getPipeById(PipeId pipeId) {
        try {
            lock.readLock().lock();
            return pipeMap.get(pipeId);
        } finally {
            lock.readLock().unlock();
        }
    }

    public void putPipe(Pipe pipe) {
        try {
            lock.writeLock().lock();
            pipeMap.put(pipe.getPipeId(), pipe);
            nameToId.put(pipe.getDbAndName(), pipe.getPipeId());
        } finally {
            lock.writeLock().unlock();
        }
    }

    public void removePipe(Pipe pipe) {
        try {
            lock.writeLock().lock();
            pipeMap.remove(pipe.getPipeId());
            nameToId.remove(pipe.getDbAndName());
        } finally {
            lock.writeLock().unlock();
        }
    }

    public void clear() {
        try {
            lock.writeLock().lock();
            pipeMap.clear();
            nameToId.clear();
        } finally {
            lock.writeLock().unlock();
        }
    }

    public Map<PipeId, Pipe> getPipesUnlock() {
        return pipeMap;
    }

    public Optional<Pipe> mayGetPipe(long id) {
        // TODO: optimize performance
        try {
            lock.readLock().lock();
            return pipeMap.values().stream().filter(x -> x.getId() == id).findAny();
        } finally {
            lock.readLock().unlock();
        }
    }

    public Optional<Pipe> mayGetPipe(PipeName name) {
        try {
            lock.readLock().lock();
            return Optional.ofNullable(getPipeByNameUnlock(name));
        } finally {
            lock.readLock().unlock();
        }
    }

    public void save(ImageWriter imageWriter) throws IOException, SRMetaBlockException {
        try {
            lock.readLock().lock();
            final int cnt = 1 + pipeMap.size();
            SRMetaBlockWriter writer = imageWriter.getBlockWriter(SRMetaBlockID.PIPE_MGR, cnt);
            writer.writeInt(pipeMap.size());
            for (Pipe pipe : pipeMap.values()) {
                writer.writeJson(pipe);
            }
            writer.close();
        } finally {
            lock.readLock().unlock();
        }
    }

}
