package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.engine.util.JsonSnapshot;

import java.util.List;
import java.util.Map;
import java.util.Set;

public record WorkflowRecovery(Options options, List<Incident> incidents) {
    public WorkflowRecovery {
        options = options == null ? new Options(Set.of()) : options;
        incidents = incidents == null ? List.of() : List.copyOf(incidents);
    }

    public static WorkflowRecovery empty() {
        return new WorkflowRecovery(null, null);
    }

    public record Options(Set<String> safeRetryNodes) {
        public Options {
            safeRetryNodes = safeRetryNodes == null ? Set.of() : Set.copyOf(safeRetryNodes);
        }
    }

    public enum Action {
        RETRY, COMPLETE
    }

    public record Request(String incidentId, Action action, Map<String, Object> outputs, String rawOutput,
                          String selectedHandle, int additionalAttempts) {
        public Request {
            outputs = outputs == null ? Map.of() : JsonSnapshot.copy(outputs);
        }
    }

    public record Incident(String incidentId, String executionId, String attemptId, long generation,
                           long interruptedAt, NodeActivation.AttemptStatus previousAttemptStatus,
                           Request resolution, long resolvedAt, boolean automatic) {
        public Incident resolve(Request request, long time, boolean auto) {
            return new Incident(incidentId, executionId, attemptId, generation, interruptedAt,
                    previousAttemptStatus, request, time, auto);
        }
    }
}
