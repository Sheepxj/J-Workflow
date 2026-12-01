package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

public final class InMemoryWorkflowCheckpointStore implements WorkflowCheckpointStore {
    private final WorkflowCheckpointCodec codec = new WorkflowCheckpointCodec();
    private final Map<String, String> checkpoints = new ConcurrentHashMap<>();
    private final Map<String, WorkflowLease> leases = new ConcurrentHashMap<>();

    @Override
    public synchronized void create(WorkflowCheckpoint checkpoint) {
        String encoded = codec.encode(checkpoint);
        if (checkpoints.putIfAbsent(checkpoint.runId(), encoded) != null) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT, "Workflow run already exists");
        }
    }

    @Override
    public synchronized WorkflowCheckpoint get(String runId) {
        String value = checkpoints.get(runId);
        if (value == null) {
            throw new NodeCustomException(ErrorCode.WORKFLOW_RUN_NOT_FOUND, "Unknown workflow run: " + runId);
        }
        return codec.decode(value);
    }

    @Override
    public synchronized void update(WorkflowCheckpoint checkpoint, long expectedRevision) {
        if (leases.containsKey(checkpoint.runId())) {
            throw conflict();
        }
        write(checkpoint, expectedRevision);
    }

    private void write(WorkflowCheckpoint checkpoint, long expectedRevision) {
        String encoded = codec.encode(checkpoint);
        checkpoints.compute(checkpoint.runId(), (runId, previous) -> {
            if (previous == null || codec.decode(previous).revision() != expectedRevision || checkpoint.revision() != expectedRevision + 1) {
                throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT, "Stale workflow checkpoint revision");
            }
            return encoded;
        });
    }

    @Override
    public synchronized Set<String> pausedRunIds() {
        return checkpoints.values().stream().map(codec::decode).filter(value -> value.status() == WorkflowGraphRun.Status.PAUSED)
                .map(WorkflowCheckpoint::runId).collect(Collectors.toUnmodifiableSet());
    }

    @Override
    public boolean supportsOwnership() {
        return true;
    }

    @Override
    public synchronized WorkflowLease.Owned createOwned(WorkflowCheckpoint checkpoint, String ownerId, long now, long duration) {
        create(checkpoint);
        return acquire(checkpoint.runId(), ownerId, now, duration);
    }

    @Override
    public synchronized WorkflowLease.Owned acquire(String runId, String ownerId, long now, long duration) {
        WorkflowCheckpoint checkpoint = get(runId);
        WorkflowLease previous = leases.get(runId);
        if (previous != null && previous.expiresAt() > now) {
            throw conflict();
        }
        WorkflowLease lease = new WorkflowLease(ownerId, previous == null ? 1 : Math.addExact(previous.epoch(), 1), Math.addExact(now, duration));
        leases.put(runId, lease);
        return new WorkflowLease.Owned(checkpoint, lease);
    }

    @Override
    public synchronized WorkflowLease renew(String runId, WorkflowLease lease, long now, long duration) {
        requireOwner(runId, lease, now);
        WorkflowLease renewed = new WorkflowLease(lease.ownerId(), lease.epoch(), Math.addExact(now, duration));
        leases.put(runId, renewed);
        return renewed;
    }

    @Override
    public synchronized boolean owns(String runId, WorkflowLease lease, long now) {
        WorkflowLease current = leases.get(runId);
        return current != null && lease != null && current.valid(lease.ownerId(), lease.epoch(), now);
    }

    @Override
    public synchronized void release(String runId, WorkflowLease lease) {
        WorkflowLease current = leases.get(runId);
        if (current != null && lease != null && current.ownerId() != null
                && current.ownerId().equals(lease.ownerId()) && current.epoch() == lease.epoch()) {
            leases.put(runId, new WorkflowLease(null, current.epoch(), 0));
        }
    }

    @Override
    public synchronized void updateOwned(WorkflowCheckpoint checkpoint, long expectedRevision, WorkflowLease lease, long now) {
        requireOwner(checkpoint.runId(), lease, now);
        write(checkpoint, expectedRevision);
    }

    @Override
    public synchronized Set<String> recoverableRunIds(long now) {
        return checkpoints.values().stream().map(codec::decode)
                .filter(value -> value.status() == WorkflowGraphRun.Status.RUNNING || value.status() == WorkflowGraphRun.Status.PAUSING)
                .filter(value -> !leases.containsKey(value.runId()) || leases.get(value.runId()).expiresAt() <= now)
                .map(WorkflowCheckpoint::runId).collect(Collectors.toUnmodifiableSet());
    }

    private void requireOwner(String runId, WorkflowLease lease, long now) {
        if (!owns(runId, lease, now)) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_OWNERSHIP_LOST, "Workflow lease expired or was replaced");
        }
    }

    private WorkflowCheckpointException conflict() {
        return new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT, "Workflow run has an active owner or requires a fenced update");
    }
}
