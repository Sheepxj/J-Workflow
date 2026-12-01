package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.TransactionException;

import javax.sql.DataSource;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

public final class JdbcWorkflowCheckpointStore implements WorkflowCheckpointStore {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final WorkflowCheckpointCodec codec;

    public JdbcWorkflowCheckpointStore(DataSource dataSource, WorkflowCheckpointCodec codec, boolean initializeSchema) {
        this.jdbc = new JdbcTemplate(dataSource);
        this.transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        this.codec = codec;
        if (initializeSchema) {
            jdbc.execute("""
                    CREATE TABLE IF NOT EXISTS workflow_graph_run (
                        run_id VARCHAR(64) PRIMARY KEY,
                        status VARCHAR(32) NOT NULL,
                        revision BIGINT NOT NULL,
                        snapshot_version INT NOT NULL,
                        definition_hash VARCHAR(64) NOT NULL,
                        state_json LONGTEXT NOT NULL
                    )
                    """);
            jdbc.execute("""
                    CREATE TABLE IF NOT EXISTS workflow_graph_lease (
                        run_id VARCHAR(64) PRIMARY KEY,
                        owner_id VARCHAR(64),
                        epoch BIGINT NOT NULL,
                        expires_at BIGINT NOT NULL,
                        FOREIGN KEY (run_id) REFERENCES workflow_graph_run(run_id) ON DELETE CASCADE
                    )
                    """);
        }
    }

    @Override
    public void create(WorkflowCheckpoint checkpoint) {
        String encoded = codec.encode(checkpoint);
        try {
            transactions.executeWithoutResult(transaction -> jdbc.update("INSERT INTO workflow_graph_run "
                            + "(run_id,status,revision,snapshot_version,definition_hash,state_json) VALUES (?,?,?,?,?,?)",
                    checkpoint.runId(), checkpoint.status().name(), checkpoint.revision(), checkpoint.formatVersion(),
                    checkpoint.definitionHash(), encoded));
        } catch (DataAccessException | TransactionException failure) {
            throw unavailable(failure);
        }
    }

    @Override
    public WorkflowCheckpoint get(String runId) {
        try {
            List<WorkflowCheckpoint> values = jdbc.query("SELECT status,revision,snapshot_version,definition_hash,state_json "
                    + "FROM workflow_graph_run WHERE run_id=?", (row, index) -> {
                WorkflowCheckpoint value = codec.decode(row.getString("state_json"));
                if (!value.runId().equals(runId) || !value.status().name().equals(row.getString("status"))
                        || value.revision() != row.getLong("revision") || value.formatVersion() != row.getInt("snapshot_version")
                        || !value.definitionHash().equals(row.getString("definition_hash"))) {
                    throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_INVALID, "Checkpoint header differs from its payload");
                }
                return value;
            }, runId);
            if (values.isEmpty()) {
                throw new NodeCustomException(ErrorCode.WORKFLOW_RUN_NOT_FOUND, "Unknown workflow run: " + runId);
            }
            return values.getFirst();
        } catch (DataAccessException | TransactionException failure) {
            throw unavailable(failure);
        }
    }

    @Override
    public void update(WorkflowCheckpoint checkpoint, long expectedRevision) {
        locked(checkpoint.runId(), () -> {
            if (lease(checkpoint.runId()) != null) {
                throw conflict();
            }
            write(checkpoint, expectedRevision);
            return null;
        });
    }

    private void write(WorkflowCheckpoint checkpoint, long expectedRevision) {
        if (checkpoint.revision() != expectedRevision + 1) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT, "Invalid workflow checkpoint revision");
        }
        String encoded = codec.encode(checkpoint);
        try {
            transactions.executeWithoutResult(transaction -> {
                int changed = jdbc.update("UPDATE workflow_graph_run SET status=?,revision=?,snapshot_version=?,definition_hash=?,state_json=? "
                                + "WHERE run_id=? AND revision=?", checkpoint.status().name(), checkpoint.revision(), checkpoint.formatVersion(),
                        checkpoint.definitionHash(), encoded, checkpoint.runId(), expectedRevision);
                if (changed != 1) {
                    throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT, "Stale workflow checkpoint revision");
                }
            });
        } catch (DataAccessException | TransactionException failure) {
            throw unavailable(failure);
        }
    }

    @Override
    public Set<String> pausedRunIds() {
        try {
            return Set.copyOf(jdbc.queryForList("SELECT run_id FROM workflow_graph_run WHERE status='PAUSED'", String.class));
        } catch (DataAccessException | TransactionException failure) {
            throw unavailable(failure);
        }
    }

    @Override
    public boolean supportsOwnership() {
        return true;
    }

    @Override
    public WorkflowLease.Owned createOwned(WorkflowCheckpoint checkpoint, String ownerId, long now, long duration) {
        try {
            return transactions.execute(transaction -> {
                create(checkpoint);
                return acquire(checkpoint.runId(), ownerId, now, duration);
            });
        } catch (DataAccessException | TransactionException failure) {
            throw unavailable(failure);
        }
    }

    @Override
    public WorkflowLease.Owned acquire(String runId, String ownerId, long now, long duration) {
        return locked(runId, () -> {
            WorkflowCheckpoint checkpoint = get(runId);
            WorkflowLease previous = lease(runId);
            if (previous != null && previous.expiresAt() > now) {
                throw conflict();
            }
            WorkflowLease next = new WorkflowLease(ownerId, previous == null ? 1 : Math.addExact(previous.epoch(), 1), Math.addExact(now, duration));
            if (previous == null) {
                jdbc.update("INSERT INTO workflow_graph_lease(run_id,owner_id,epoch,expires_at) VALUES (?,?,?,?)",
                        runId, next.ownerId(), next.epoch(), next.expiresAt());
            } else {
                jdbc.update("UPDATE workflow_graph_lease SET owner_id=?,epoch=?,expires_at=? WHERE run_id=?",
                        next.ownerId(), next.epoch(), next.expiresAt(), runId);
            }
            return new WorkflowLease.Owned(checkpoint, next);
        });
    }

    @Override
    public WorkflowLease renew(String runId, WorkflowLease owner, long now, long duration) {
        return locked(runId, () -> {
            requireOwner(runId, owner, now);
            long expiry = Math.addExact(now, duration);
            jdbc.update("UPDATE workflow_graph_lease SET expires_at=? WHERE run_id=?", expiry, runId);
            return new WorkflowLease(owner.ownerId(), owner.epoch(), expiry);
        });
    }

    @Override
    public boolean owns(String runId, WorkflowLease owner, long now) {
        try {
            WorkflowLease current = lease(runId);
            return current != null && owner != null && current.valid(owner.ownerId(), owner.epoch(), now);
        } catch (DataAccessException failure) {
            throw unavailable(failure);
        }
    }

    @Override
    public void release(String runId, WorkflowLease owner) {
        if (owner == null) {
            return;
        }
        locked(runId, () -> {
            jdbc.update("UPDATE workflow_graph_lease SET owner_id=NULL,expires_at=0 WHERE run_id=? AND owner_id=? AND epoch=?",
                    runId, owner.ownerId(), owner.epoch());
            return null;
        });
    }

    @Override
    public void updateOwned(WorkflowCheckpoint checkpoint, long expectedRevision, WorkflowLease owner, long now) {
        locked(checkpoint.runId(), () -> {
            requireOwner(checkpoint.runId(), owner, now);
            write(checkpoint, expectedRevision);
            return null;
        });
    }

    @Override
    public Set<String> recoverableRunIds(long now) {
        try {
            return Set.copyOf(jdbc.queryForList("SELECT r.run_id FROM workflow_graph_run r LEFT JOIN workflow_graph_lease l ON r.run_id=l.run_id "
                    + "WHERE r.status IN ('RUNNING','PAUSING') AND (l.run_id IS NULL OR l.expires_at<=?)", String.class, now));
        } catch (DataAccessException failure) {
            throw unavailable(failure);
        }
    }

    private WorkflowLease lease(String runId) {
        List<WorkflowLease> values = jdbc.query("SELECT owner_id,epoch,expires_at FROM workflow_graph_lease WHERE run_id=?",
                (row, index) -> new WorkflowLease(row.getString(1), row.getLong(2), row.getLong(3)), runId);
        return values.isEmpty() ? null : values.getFirst();
    }

    private void requireOwner(String runId, WorkflowLease owner, long now) {
        if (!owns(runId, owner, now)) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_OWNERSHIP_LOST, "Workflow lease expired or was replaced");
        }
    }

    private <T> T locked(String runId, Supplier<T> operation) {
        try {
            return transactions.execute(transaction -> {
                List<String> found = jdbc.queryForList("SELECT run_id FROM workflow_graph_run WHERE run_id=? FOR UPDATE", String.class, runId);
                if (found.isEmpty()) {
                    throw new NodeCustomException(ErrorCode.WORKFLOW_RUN_NOT_FOUND, "Unknown workflow run: " + runId);
                }
                return operation.get();
            });
        } catch (DataAccessException | TransactionException failure) {
            throw unavailable(failure);
        }
    }

    private WorkflowCheckpointException conflict() {
        return new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT, "Workflow run has an active owner or requires a fenced update");
    }

    private WorkflowCheckpointException unavailable(RuntimeException failure) {
        return new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_STORAGE_ERROR, "Cannot access workflow checkpoint storage", failure);
    }
}
