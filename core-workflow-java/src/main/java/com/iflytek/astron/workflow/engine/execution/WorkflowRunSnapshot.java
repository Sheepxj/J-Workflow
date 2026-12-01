package com.iflytek.astron.workflow.engine.execution;

import java.util.List;
import java.util.Map;
import java.util.Set;

public record WorkflowRunSnapshot(String runId, String flowId, String chatId, WorkflowGraphRun.Status status,
                                  long startedAt, long deadline, WorkflowExecutionLimits limits,
                                  Map<String, Object> outputs, Integer errorCode, String error,
                                  Map<String, Map<String, Object>> variables, List<NodeActivation> executions,
                                  List<WorkflowGraphRun.Token> pending, WorkflowGraphRun.Token currentToken,
                                  Map<String, List<WorkflowGraphRun.Token>> arrivals, Set<String> breakpoints,
                                  String breakpointExecutionId, int physicalAttempts, long lastEventSequence,
                                  long revision, String definitionHash, int snapshotVersion, WorkflowRecovery recovery,
                                  WorkflowLease lease, boolean ownershipLost, WorkflowParallelState parallel, String implementation) {
}
