package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.engine.util.JsonSnapshot;

import java.util.Map;

public record WorkflowRunEvent(long sequence, long timestamp, Type type, String runId, String executionId,
                               String activationId, String nodeId, Map<String, Object> data) {
    public WorkflowRunEvent {
        data = JsonSnapshot.copy(data);
    }

    public enum Type {
        RUN_STARTED, RUN_PAUSING, RUN_PAUSED, RUN_RESUMED, RUN_SUCCEEDED, RUN_FAILED, RUN_CANCELLED,
        BREAKPOINT_REACHED, NODE_READY, NODE_RUNNING, NODE_COMPLETED, NODE_CANCELLED,
        ATTEMPT_STARTED, ATTEMPT_COMPLETED, SUCCESSORS_SELECTED, RUN_TAKEN_OVER, RECOVERY_REQUIRED, RECOVERY_RESOLVED,
        PARALLEL_STARTED, PARALLEL_ARRIVED, PARALLEL_JOINED
    }
}
