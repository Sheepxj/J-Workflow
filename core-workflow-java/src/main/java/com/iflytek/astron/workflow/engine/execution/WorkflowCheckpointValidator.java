package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.engine.constants.NodeExecStatusEnum;
import com.iflytek.astron.workflow.exception.ErrorCode;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Objects;
import java.util.Map;
import java.util.Set;

final class WorkflowCheckpointValidator {
    private WorkflowCheckpointValidator() {
    }

    static void validate(WorkflowCheckpoint saved, WorkflowGraph graph) {
        try {
            check(saved.outputs() != null && saved.context().variables() != null && saved.context().histories() != null
                    && saved.context().executions() != null && saved.context().activationCounts() != null
                    && saved.context().lastExecutions() != null && saved.context().events() != null
                    && saved.scheduler().traversals() != null && saved.scheduler().arrivals() != null, "Missing snapshot state");
            String chatId = graph.chatId() == null || graph.chatId().isBlank() ? saved.runId() : graph.chatId();
            check(graph.nodeIds().containsAll(saved.breakpoints()), "Unknown breakpoint");
            check(saved.context().sid() != null && !saved.context().sid().isBlank(), "Missing run identity");
            check(saved.issued().keySet().equals(saved.scheduler().traversals().keySet()), "Incomplete traversal history");
            check(saved.issued().keySet().containsAll(saved.consumed()), "Unknown consumed token");
            Map<String, WorkflowCheckpoint.Activation> executions = new HashMap<>();
            Map<String, Integer> counts = new HashMap<>();
            Set<String> activations = new HashSet<>();
            Set<String> attempts = new HashSet<>();
            WorkflowRecovery recovery = saved.recovery() == null ? WorkflowRecovery.empty() : saved.recovery();
            check(saved.formatVersion() == 1 || saved.recovery() != null, "Missing recovery state");
            check(graph.nodeIds().containsAll(recovery.options().safeRetryNodes()), "Unknown safe retry node");
            for (WorkflowCheckpoint.Activation execution : saved.context().executions()) {
                check(execution.inputs() != null && execution.inputOrigins() != null && execution.variables() != null
                        && execution.initialHistory() != null && execution.attempts() != null, "Missing fixed execution state");
                check(execution.inputs().keySet().equals(execution.inputOrigins().keySet()), "Fixed input origins differ");
                check(graph.nodeIds().contains(execution.nodeId()) && execution.status() != null, "Unknown execution node or state");
                check(executions.put(execution.executionId(), execution) == null && activations.add(execution.activationId()), "Duplicate execution identity");
                int number = counts.merge(execution.nodeId(), 1, Integer::sum);
                check(number == execution.activationNo() && execution.retryCount() >= 0, "Invalid activation or retry count");
                check(execution.generation() >= 0 && execution.additionalAttempts() >= 0, "Invalid execution generation or allowance");
                String keyPrefix = saved.runId() + ":" + execution.executionId();
                check(saved.formatVersion() == 1 || execution.idempotencyKey() != null
                        && (execution.idempotencyKey().equals(keyPrefix) || execution.idempotencyKey().startsWith(keyPrefix + ":")
                        && execution.idempotencyKey().substring(keyPrefix.length() + 1).matches("[0-9a-f]{24}")), "Invalid activation idempotency key");
                WorkflowGraphRun.Token token = saved.issued().get(execution.activationId());
                check(token != null && token.targetNodeId().equals(execution.nodeId()) && saved.consumed().contains(token.id()), "Execution has no consumed arrival");
                int attemptNo = 0;
                for (NodeActivation.Attempt attempt : execution.attempts()) {
                    check(attempts.add(attempt.attemptId()) && attempt.attemptNo() == ++attemptNo, "Invalid attempt identity");
                    check(attempt.status() != null && attempt.generation() >= 0 && attempt.generation() <= execution.generation()
                            && attempt.ownerEpoch() >= 0, "Invalid attempt state or generation");
                    if (saved.status() == WorkflowGraphRun.Status.PAUSED || saved.status() == WorkflowGraphRun.Status.RECOVERY_REQUIRED) {
                        check(attempt.status() != NodeActivation.AttemptStatus.RUNNING, "Paused checkpoint contains a running attempt");
                    }
                }
                if (execution.status() == NodeActivation.Status.SUCCEEDED || execution.status() == NodeActivation.Status.FAILED) {
                    check(execution.result() != null, "Completed execution has no result");
                }
                if (saved.status() == WorkflowGraphRun.Status.PAUSED || saved.status() == WorkflowGraphRun.Status.RECOVERY_REQUIRED) {
                    check(execution.status() != NodeActivation.Status.RUNNING, "Paused checkpoint contains a running execution");
                    if (execution.status() == NodeActivation.Status.READY) {
                        check(reserved(saved, execution.executionId()) && (execution.attempts().isEmpty()
                                || execution.generation() > 0 && execution.attempts().stream().noneMatch(value -> value.status() == NodeActivation.AttemptStatus.RUNNING)), "Unbound ready execution");
                    }
                }
                execution.initialHistory().forEach(item -> check(item.nodeId().equals(execution.nodeId()) && item.chatId().equals(chatId)
                        && item.userInputs() != null && item.llmThinking() != null && item.llmResponses() != null, "Fixed model history identity differs"));
            }
            saved.context().histories().forEach((nodeId, history) -> {
                check(nodeId != null && !nodeId.isBlank() && history != null, "Invalid model history node");
                history.forEach(item -> check(item.nodeId().equals(nodeId) && item.chatId().equals(chatId)
                        && item.userInputs() != null && item.llmThinking() != null && item.llmResponses() != null, "Model history identity differs"));
            });
            Set<String> incidents = new HashSet<>();
            for (WorkflowRecovery.Incident incident : recovery.incidents()) {
                WorkflowCheckpoint.Activation execution = executions.get(incident.executionId());
                check(incident.incidentId() != null && incidents.add(incident.incidentId()) && execution != null
                        && incident.generation() >= 0 && incident.generation() <= execution.generation(), "Invalid recovery incident");
                check(incident.attemptId() == null || execution.attempts().stream().anyMatch(attempt -> attempt.attemptId().equals(incident.attemptId())), "Unknown interrupted attempt");
                if (incident.resolution() == null) {
                    check(execution.status() == NodeActivation.Status.INTERRUPTED && (saved.status() == WorkflowGraphRun.Status.RECOVERY_REQUIRED
                                    || saved.status() == WorkflowGraphRun.Status.CANCELLED),
                            "Unresolved incident has no interrupted execution");
                } else {
                    check(incident.incidentId().equals(incident.resolution().incidentId()) && incident.resolution().action() != null,
                            "Invalid recovery resolution");
                }
            }
            for (WorkflowCheckpoint.Activation execution : executions.values()) {
                long retries = recovery.incidents().stream().filter(incident -> incident.executionId().equals(execution.executionId())
                        && incident.resolution() != null && incident.resolution().action() == WorkflowRecovery.Action.RETRY).count();
                long granted = recovery.incidents().stream().filter(incident -> incident.executionId().equals(execution.executionId())
                        && incident.resolution() != null).mapToLong(incident -> incident.resolution().additionalAttempts()).sum();
                check(execution.generation() == retries && execution.additionalAttempts() == granted, "Recovery generation or explicit allowance differs from its audit history");
            }
            if (saved.status() == WorkflowGraphRun.Status.RECOVERY_REQUIRED) {
                check(recovery.incidents().stream().anyMatch(incident -> incident.resolution() == null)
                        && saved.context().runningExecution() == null && !saved.context().dispatchAllowed(), "Missing unresolved recovery state");
            }
            saved.context().variables().forEach((nodeId, outputs) -> check(graph.nodeIds().contains(nodeId) && outputs != null, "Invalid variable snapshot"));
            check(counts.equals(saved.context().activationCounts()), "Activation counts differ from execution history");
            check(activations.containsAll(saved.passedBreakpoints()), "Unknown breakpoint pass marker");
            saved.context().lastExecutions().forEach((nodeId, executionId) -> {
                WorkflowCheckpoint.Activation execution = executions.get(executionId);
                check(execution != null && nodeId.equals(execution.nodeId()) && execution.result() != null, "Unknown variable producer");
            });
            saved.issued().forEach((id, token) -> {
                check(id.equals(token.id()) && graph.nodeIds().contains(token.targetNodeId()), "Invalid issued token");
                if (token.sourceExecutionId() == null) {
                    check(token.edgeIndex() == null && token.targetNodeId().equals(graph.startNodeId()), "Invalid initial token");
                } else {
                    WorkflowCheckpoint.Activation source = executions.get(token.sourceExecutionId());
                    check(source != null && graph.outgoing(source.nodeId()).stream().anyMatch(edge ->
                            edge.edgeIndex() == token.edgeIndex() && edge.target().equals(token.targetNodeId())), "Invalid token source or edge");
                }
            });
            saved.pending().forEach(token -> check(token.equals(saved.issued().get(token.id())), "Unknown pending token"));
            saved.scheduler().traversals().values().forEach(value -> check(graph.nodeIds().containsAll(value.path()), "Unknown traversal node"));
            saved.scheduler().arrivals().forEach((id, arrivals) -> {
                check(!arrivals.isEmpty() && id.equals(arrivals.getFirst().id()), "Invalid merged arrival identity");
                Set<String> unique = new HashSet<>();
                for (WorkflowGraphRun.Token token : arrivals) {
                    check(unique.add(token.id()) && token.equals(saved.issued().get(token.id())) && saved.consumed().contains(token.id())
                            && token.targetNodeId().equals(arrivals.getFirst().targetNodeId()), "Invalid merged arrival");
                }
            });
            if (saved.currentToken() != null) {
                WorkflowCheckpoint.Activation current = executions.get(saved.currentExecutionId());
                check(saved.currentToken().equals(saved.issued().get(saved.currentToken().id())) && current != null
                        && current.activationId().equals(saved.currentToken().id()), "Invalid reserved execution");
            }
            if (saved.breakpointExecutionId() != null) {
                var execution = executions.get(saved.breakpointExecutionId());
                check(execution != null && reserved(saved, execution.executionId()) && execution.status() == NodeActivation.Status.READY
                        && saved.breakpoints().contains(execution.nodeId()), "Invalid breakpoint position");
            }
            validateParallel(saved, graph, executions);
            if (saved.status() == WorkflowGraphRun.Status.PAUSED) {
                check(saved.context().runningExecution() == null && !saved.context().dispatchAllowed() && saved.context().resultsAllowed(), "Paused admission state differs");
            }
            long sequence = 0;
            for (WorkflowRunEvent event : saved.context().events()) {
                check(event.sequence() == ++sequence && event.runId().equals(saved.runId()), "Invalid event sequence");
                if (event.executionId() != null) {
                    check(executions.containsKey(event.executionId()), "Unknown event execution");
                    WorkflowCheckpoint.Activation execution = executions.get(event.executionId());
                    check(execution.nodeId().equals(event.nodeId()) && execution.activationId().equals(event.activationId()), "Event identity differs from execution");
                }
            }
            long expected;
            try {
                expected = Math.addExact(saved.startedAt(), saved.limits().maxDurationMs());
            } catch (ArithmeticException overflow) {
                expected = Long.MAX_VALUE;
            }
            check(saved.deadline() == expected, "Run budget was changed");
        } catch (NullPointerException | IllegalArgumentException | ArithmeticException invalid) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_INVALID, "Incomplete workflow checkpoint", invalid);
        }
    }

    private static boolean reserved(WorkflowCheckpoint saved, String executionId) {
        return executionId.equals(saved.currentExecutionId()) && saved.currentToken() != null
                || saved.parallel() != null && saved.parallel().batch() != null
                && saved.parallel().batch().branches().stream().anyMatch(branch -> executionId.equals(branch.executionId()));
    }

    private static void validateParallel(WorkflowCheckpoint saved, WorkflowGraph graph,
                                         Map<String, WorkflowCheckpoint.Activation> executions) {
        var state = saved.parallel();
        if (state == null || !state.enabled()) {
            check(state == null || state.batch() == null, "Serial snapshot contains a parallel batch");
            return;
        }
        var batch = state.batch();
        if (batch == null) {
            return;
        }
        var region = WorkflowParallelPlan.compile(graph).regions()
                .get(batch.branches().stream().map(WorkflowParallelState.Branch::edgeIndex).toList());
        var fork = executions.get(batch.forkExecutionId());
        check(region != null && fork != null && fork.result() != null && fork.activationId().equals(batch.id())
                && fork.nodeId().equals(region.fork()) && region.join().equals(batch.joinNodeId()), "Unknown parallel fork or join");
        check(saved.currentToken() == null && saved.status() != WorkflowGraphRun.Status.SUCCEEDED
                && batch.branches().stream().anyMatch(branch -> !branch.arrived()), "Invalid active parallel batch");
        var expectedBaseline = new WorkflowParallelState.Frame(saved.context().variables(), saved.context().lastExecutions()).without(region.members());
        check(batch.baseline().equals(expectedBaseline), "Parallel baseline differs from the fork variables");
        Set<String> heads = new HashSet<>();
        Set<String> reserved = new HashSet<>();
        for (var branch : batch.branches()) {
            var token = branch.token();
            var members = region.branches().get(branch.edgeIndex());
            check(heads.add(token.id()) && token.equals(saved.issued().get(token.id()))
                    && (branch.arrived() ? token.targetNodeId().equals(batch.joinNodeId()) : members.contains(token.targetNodeId())),
                    "Parallel branch head is invalid");
            check(saved.pending().stream().noneMatch(token::equals), "Parallel branch head is already pending globally");
            if (branch.executionId() == null) {
                check(!saved.consumed().contains(token.id()), "Unreserved parallel token was consumed");
            } else {
                var execution = executions.get(branch.executionId());
                check(!branch.arrived() && execution != null && reserved.add(execution.executionId())
                        && execution.activationId().equals(token.id()) && saved.consumed().contains(token.id()), "Invalid parallel reservation");
            }
            if (branch.failure() != null) {
                var failed = executions.get(branch.executionId());
                check(!branch.arrived() && failed != null && failed.result() != null, "Parallel routing failure has no accepted result");
            }
            var lineage = branchLineage(saved, executions, batch, branch, members);
            var writes = branch.writes();
            Map<String, String> producers = new HashMap<>();
            Map<String, Map<String, Object>> variables = new HashMap<>();
            for (String id : lineage) {
                var execution = executions.get(id);
                var result = execution.result();
                if (result != null && result.status() != null && (result.status().isSuccess()
                        || result.status() == NodeExecStatusEnum.ERR_CODE_MSG)) {
                    producers.put(execution.nodeId(), id);
                    variables.put(execution.nodeId(), result.outputs());
                }
            }
            check(writes.producers().equals(producers) && writes.variables().equals(variables), "Parallel writes differ from this batch's accepted results");
        }
        var running = saved.context().executions().stream()
                .filter(execution -> execution.status() == NodeActivation.Status.RUNNING).map(WorkflowCheckpoint.Activation::executionId).toList();
        check(reserved.containsAll(running) && Objects.equals(saved.context().runningExecution(), running.isEmpty() ? null : running.getFirst()),
                "Parallel running executions differ from branch reservations");
    }

    private static Set<String> branchLineage(WorkflowCheckpoint saved, Map<String, WorkflowCheckpoint.Activation> executions,
                                              WorkflowParallelState.Batch batch, WorkflowParallelState.Branch branch, Set<String> members) {
        Set<String> lineage = new HashSet<>();
        if (branch.executionId() != null) {
            lineage.add(branch.executionId());
        }
        var cursor = branch.token();
        while (!batch.forkExecutionId().equals(cursor.sourceExecutionId())) {
            var source = executions.get(cursor.sourceExecutionId());
            check(source != null && source.result() != null && members.contains(source.nodeId())
                    && lineage.add(source.executionId()), "Parallel arrival came from another branch or batch");
            cursor = saved.issued().get(source.activationId());
        }
        check(Objects.equals(cursor.edgeIndex(), branch.edgeIndex()), "Parallel arrival has the wrong fork edge");
        return lineage;
    }

    private static void check(boolean valid, String message) {
        if (!valid) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_INVALID, message);
        }
    }
}
