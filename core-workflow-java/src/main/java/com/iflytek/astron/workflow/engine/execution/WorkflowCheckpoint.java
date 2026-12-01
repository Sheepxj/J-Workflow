package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.engine.constants.NodeExecStatusEnum;
import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.callbacks.GenerateUsage;
import com.iflytek.astron.workflow.engine.integration.model.LlmChatHistory.ChatItem;
import com.iflytek.astron.workflow.engine.util.JsonSnapshot;
import com.iflytek.astron.workflow.exception.NodeCustomException;

import java.util.List;
import java.util.Map;
import java.util.Set;

public record WorkflowCheckpoint(int formatVersion, String implementation, String definitionJson, String definitionHash,
                                  String runId, long revision, WorkflowGraphRun.Status status, long startedAt, long deadline,
                                  WorkflowExecutionLimits limits, Map<String, Object> outputs, Integer errorCode, String error,
                                  Context context, List<WorkflowGraphRun.Token> pending, Map<String, WorkflowGraphRun.Token> issued,
                                  Set<String> consumed, Scheduler scheduler, Set<String> breakpoints, Set<String> passedBreakpoints,
                                  WorkflowGraphRun.Token currentToken, String currentExecutionId, String breakpointExecutionId,
                                  boolean endReached, WorkflowRecovery recovery, WorkflowParallelState parallel) {
    public static final int FORMAT_VERSION = 3;
    public static final String IMPLEMENTATION = "legacy-control-flow";

    public WorkflowCheckpoint withRevision(long value) {
        return new WorkflowCheckpoint(formatVersion, implementation, definitionJson, definitionHash, runId, value, status,
                startedAt, deadline, limits, outputs, errorCode, error, context, pending, issued, consumed, scheduler,
                breakpoints, passedBreakpoints, currentToken, currentExecutionId, breakpointExecutionId, endReached, recovery, parallel);
    }

    public WorkflowCheckpoint(int formatVersion, String implementation, String definitionJson, String definitionHash,
                              String runId, long revision, WorkflowGraphRun.Status status, long startedAt, long deadline,
                              WorkflowExecutionLimits limits, Map<String, Object> outputs, Integer errorCode, String error,
                              Context context, List<WorkflowGraphRun.Token> pending, Map<String, WorkflowGraphRun.Token> issued,
                              Set<String> consumed, Scheduler scheduler, Set<String> breakpoints, Set<String> passedBreakpoints,
                              WorkflowGraphRun.Token currentToken, String currentExecutionId, String breakpointExecutionId,
                              boolean endReached) {
        this(formatVersion, implementation, definitionJson, definitionHash, runId, revision, status, startedAt, deadline,
                limits, outputs, errorCode, error, context, pending, issued, consumed, scheduler, breakpoints,
                passedBreakpoints, currentToken, currentExecutionId, breakpointExecutionId, endReached, WorkflowRecovery.empty(), WorkflowParallelState.serial());
    }

    public WorkflowCheckpoint(int formatVersion, String implementation, String definitionJson, String definitionHash,
                              String runId, long revision, WorkflowGraphRun.Status status, long startedAt, long deadline,
                              WorkflowExecutionLimits limits, Map<String, Object> outputs, Integer errorCode, String error,
                              Context context, List<WorkflowGraphRun.Token> pending, Map<String, WorkflowGraphRun.Token> issued,
                              Set<String> consumed, Scheduler scheduler, Set<String> breakpoints, Set<String> passedBreakpoints,
                              WorkflowGraphRun.Token currentToken, String currentExecutionId, String breakpointExecutionId,
                              boolean endReached, WorkflowRecovery recovery) {
        this(formatVersion, implementation, definitionJson, definitionHash, runId, revision, status, startedAt, deadline,
                limits, outputs, errorCode, error, context, pending, issued, consumed, scheduler, breakpoints,
                passedBreakpoints, currentToken, currentExecutionId, breakpointExecutionId, endReached, recovery, WorkflowParallelState.serial());
    }

    public record Context(String sid, Map<String, Map<String, Object>> variables, Map<String, List<ChatItem>> histories,
                           List<Activation> executions, Map<String, Integer> activationCounts, Map<String, String> lastExecutions,
                           String runningExecution, boolean dispatchAllowed, boolean resultsAllowed, List<WorkflowRunEvent> events) {
    }

    public record Activation(String executionId, String activationId, String nodeId, int activationNo,
                              NodeActivation.Status status, Map<String, Object> inputs, Map<String, NodeActivation.InputOrigin> inputOrigins,
                              Map<String, Map<String, Object>> variables, List<ChatItem> initialHistory, Result result,
                              List<NodeActivation.Attempt> attempts, int retryCount, long generation, int additionalAttempts,
                              String idempotencyKey) {
        public Activation(String executionId, String activationId, String nodeId, int activationNo, NodeActivation.Status status,
                          Map<String, Object> inputs, Map<String, NodeActivation.InputOrigin> inputOrigins,
                          Map<String, Map<String, Object>> variables, List<ChatItem> initialHistory, Result result,
                          List<NodeActivation.Attempt> attempts, int retryCount) {
            this(executionId, activationId, nodeId, activationNo, status, inputs, inputOrigins, variables, initialHistory,
                    result, attempts, retryCount, 0, 0, null);
        }
    }

    public record Scheduler(Map<String, Traversal> traversals, Map<String, List<WorkflowGraphRun.Token>> arrivals) {
    }

    public record Traversal(List<String> path, boolean feedback) {
    }

    public record Result(Map<String, Object> inputs, Map<String, Object> outputs, Map<String, Object> errorOutputs,
                          String rawOutput, String nodeAnswerContent, String nodeAnswerReasoningContent,
                          int completionTokens, int promptTokens, int totalTokens, NodeExecStatusEnum status,
                          String selectedHandle, Integer errorCode, String error) {
        public static Result from(NodeRunResult value) {
            if (value == null) {
                return null;
            }
            GenerateUsage usage = value.getTokenCost();
            return new Result(JsonSnapshot.copy(value.getInputs()), JsonSnapshot.copy(value.getOutputs()),
                    JsonSnapshot.copy(value.getErrorOutputs()), value.getRawOutput(), value.getNodeAnswerContent(),
                    value.getNodeAnswerReasoningContent(), usage == null ? 0 : usage.getCompletionTokens(),
                    usage == null ? 0 : usage.getPromptTokens(), usage == null ? 0 : usage.getTotalTokens(),
                    value.getStatus(), value.getSelectedHandle(), value.getError() == null ? null : value.getError().getCode(),
                    value.getError() == null ? null : value.getError().getMessage());
        }

        public NodeRunResult toResult() {
            NodeRunResult value = new NodeRunResult();
            value.setInputs(JsonSnapshot.copy(inputs));
            value.setOutputs(JsonSnapshot.copy(outputs));
            value.setErrorOutputs(JsonSnapshot.copy(errorOutputs));
            value.setRawOutput(rawOutput);
            value.setNodeAnswerContent(nodeAnswerContent);
            value.setNodeAnswerReasoningContent(nodeAnswerReasoningContent);
            value.setTokenCost(new GenerateUsage(completionTokens, promptTokens, totalTokens));
            value.setStatus(status);
            value.setSelectedHandle(selectedHandle);
            value.setError(errorCode == null ? null : new NodeCustomException(errorCode, error));
            return value;
        }
    }
}
