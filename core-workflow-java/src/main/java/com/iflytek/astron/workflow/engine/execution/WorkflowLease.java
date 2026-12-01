package com.iflytek.astron.workflow.engine.execution;

public record WorkflowLease(String ownerId, long epoch, long expiresAt) {
    public boolean valid(String owner, long generation, long now) {
        return ownerId != null && ownerId.equals(owner) && epoch == generation && expiresAt > now;
    }

    public record Owned(WorkflowCheckpoint checkpoint, WorkflowLease lease) {
    }
}
