package com.iflytek.astron.workflow.engine.execution;

import java.util.Set;

public interface WorkflowCheckpointStore {
    void create(WorkflowCheckpoint checkpoint);

    WorkflowCheckpoint get(String runId);

    void update(WorkflowCheckpoint checkpoint, long expectedRevision);

    Set<String> pausedRunIds();

    default boolean supportsOwnership() {
        return false;
    }

    default WorkflowLease.Owned acquire(String runId, String ownerId, long now, long duration) {
        throw new UnsupportedOperationException("Ownership is not supported by this checkpoint store");
    }

    default WorkflowLease.Owned createOwned(WorkflowCheckpoint checkpoint, String ownerId, long now, long duration) {
        throw new UnsupportedOperationException("Atomic ownership creation is not supported by this checkpoint store");
    }

    default WorkflowLease renew(String runId, WorkflowLease lease, long now, long duration) {
        throw new UnsupportedOperationException("Ownership is not supported by this checkpoint store");
    }

    default boolean owns(String runId, WorkflowLease lease, long now) {
        return false;
    }

    default void release(String runId, WorkflowLease lease) {
        throw new UnsupportedOperationException("Ownership is not supported by this checkpoint store");
    }

    default void updateOwned(WorkflowCheckpoint checkpoint, long expectedRevision, WorkflowLease lease, long now) {
        throw new UnsupportedOperationException("Ownership is not supported by this checkpoint store");
    }

    default Set<String> recoverableRunIds(long now) {
        return Set.of();
    }
}
