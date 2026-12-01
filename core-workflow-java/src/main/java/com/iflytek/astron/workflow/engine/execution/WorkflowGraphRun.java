package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.constants.NodeExecStatusEnum;
import com.iflytek.astron.workflow.engine.util.JsonSnapshot;
import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.time.Clock;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.function.Supplier;
import java.util.function.Consumer;

@Slf4j
public final class WorkflowGraphRun {
    @Getter
    private final WorkflowRunContext context;
    @Getter
    private final WorkflowExecutionLimits limits;
    @Getter
    private final long startedAt;
    @Getter
    private final long deadline;
    private final WorkflowGraph graph;
    private final ArrayDeque<Token> pending = new ArrayDeque<>();
    private final WorkflowTokenScheduler scheduler;
    private final Map<String, Token> issued = new HashMap<>();
    private final Set<String> consumed = new HashSet<>();
    private final Set<String> breakpoints;
    private final Set<String> passedBreakpoints = new HashSet<>();
    private volatile Status status = Status.RUNNING;
    private Map<String, Object> outputs = Map.of();
    private Integer errorCode;
    private String error;
    private boolean advancing;
    private boolean endReached;
    private Token currentToken;
    private String currentExecutionId;
    private String breakpointExecutionId;
    private Future<NodeActivation> dispatched;
    private WorkflowCheckpointStore store;
    private long revision;
    private int transactionDepth;
    private boolean storageFailed;
    private String ownerId;
    private Clock clock;
    private long leaseDuration;
    private volatile WorkflowLease lease;
    private volatile boolean ownershipLost;
    private boolean activeView;
    private WorkflowRecovery recovery = WorkflowRecovery.empty();
    private WorkflowParallelPlan parallelPlan;
    private WorkflowParallelState parallel = WorkflowParallelState.serial();
    private final Map<String, Future<NodeActivation>> branchCalls = new LinkedHashMap<>();

    WorkflowGraphRun(WorkflowGraph graph, WorkflowRunContext context, WorkflowExecutionLimits limits,
                     long startedAt, long deadline, Set<String> breakpoints) {
        this.graph = graph;
        this.scheduler = new WorkflowTokenScheduler(graph);
        this.context = context;
        this.limits = limits;
        this.startedAt = startedAt;
        this.deadline = deadline;
        if (breakpoints != null && breakpoints.stream().anyMatch(nodeId -> nodeId == null || nodeId.isBlank())) {
            throw new NodeCustomException(ErrorCode.INVALID_NODE_CONFIGURATION, "Breakpoint node ID required");
        }
        this.breakpoints = breakpoints == null ? Set.of() : Set.copyOf(breakpoints);
        if (!graph.nodeIds().containsAll(this.breakpoints)) {
            throw new NodeCustomException(ErrorCode.INVALID_NODE_CONFIGURATION, "Breakpoint references an unknown node");
        }
        issue(graph.startNodeId(), null, null);
        context.event(WorkflowRunEvent.Type.RUN_STARTED, null, Map.of());
    }

    public Status status() {
        synchronized (context) {
            return status;
        }
    }

    public WorkflowCheckpoint checkpoint() {
        synchronized (context) {
            return new WorkflowCheckpoint(WorkflowCheckpoint.FORMAT_VERSION, WorkflowCheckpoint.IMPLEMENTATION,
                    graph.definitionJson(), graph.definitionHash(), context.getRunId(), revision, status, startedAt, deadline,
                    limits, outputs, errorCode, error, context.checkpoint(), List.copyOf(pending), Map.copyOf(issued),
                    Set.copyOf(consumed), scheduler.checkpoint(), breakpoints, Set.copyOf(passedBreakpoints),
                    currentToken, currentExecutionId, breakpointExecutionId, endReached, recovery, parallel);
        }
    }

    void attach(WorkflowCheckpointStore store, boolean create) {
        synchronized (context) {
            if (create) {
                if (store.supportsOwnership()) {
                    lease = store.createOwned(checkpoint(), ownerId, clock.millis(), leaseDuration).lease();
                } else {
                    store.create(checkpoint());
                }
            }
            this.store = store;
            context.attach(this);
            if (create) {
                ensureOwner();
            }
            if (store.supportsOwnership()) {
                context.callback().setDeliveryGuard(this::callbackAllowed);
            }
        }
    }

    void configureOwner(String ownerId, Clock clock, long duration) {
        this.ownerId = ownerId;
        this.clock = clock;
        this.leaseDuration = duration;
    }

    void acceptLease(WorkflowLease value) {
        lease = value;
        activeView = false;
    }

    void activeView(boolean value) {
        activeView = value;
    }

    public boolean ownershipLost() {
        return ownershipLost;
    }

    boolean canDrive() {
        return !activeView && !ownershipLost;
    }

    void abandon() {
        synchronized (context) {
            if (status.terminal()) {
                releaseOwner();
            }
            ownershipLost = true;
        }
    }

    boolean ownershipValid() {
        if (store == null || !store.supportsOwnership()) {
            return true;
        }
        WorkflowLease current = lease;
        if (ownershipLost || activeView || current == null) {
            return false;
        }
        try {
            if (current.expiresAt() > clock.millis() && store.owns(context.getRunId(), current, clock.millis())) {
                return true;
            }
        } catch (RuntimeException failure) {
            ownershipLost = true;
            return false;
        }
        ownershipLost = true;
        return false;
    }

    private boolean callbackAllowed() {
        synchronized (context) {
            if (ownershipLost || activeView) {
                return false;
            }
            if (lease != null) {
                return ownershipValid();
            }
            return store.get(context.getRunId()).revision() == revision;
        }
    }

    long ownerEpoch() {
        WorkflowLease current = lease;
        return current == null ? 0 : current.epoch();
    }

    void heartbeat() {
        synchronized (context) {
            if (lease == null || ownershipLost || storageFailed) {
                return;
            }
            if (lease.expiresAt() - clock.millis() > leaseDuration / 2) {
                return;
            }
            try {
                lease = store.renew(context.getRunId(), lease, clock.millis(), leaseDuration);
            } catch (RuntimeException failure) {
                ownershipLost = true;
            }
        }
    }

    void releaseOwner() {
        synchronized (context) {
            if (lease != null && !ownershipLost) {
                store.release(context.getRunId(), lease);
                lease = null;
            }
        }
    }

    private void ensureOwner() {
        if (store == null || !store.supportsOwnership()) {
            return;
        }
        if (ownershipLost || activeView) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_OWNERSHIP_LOST, "Reload and recover the persisted run before controlling it");
        }
        if (lease == null) {
            WorkflowLease.Owned owned = store.acquire(context.getRunId(), ownerId, clock.millis(), leaseDuration);
            if (owned.checkpoint().revision() != revision) {
                store.release(context.getRunId(), owned.lease());
                throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT, "Reload the current workflow revision");
            }
            lease = owned.lease();
        }
        if (!ownershipValid()) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_OWNERSHIP_LOST, "Workflow lease expired or was replaced");
        }
    }

    <T> T transition(Supplier<T> mutation) {
        synchronized (context) {
            if (store == null || transactionDepth != 0 || storageFailed) {
                return mutation.get();
            }
            ensureOwner();
            WorkflowCheckpoint before = checkpoint();
            WorkflowRunContext.Memory memory = context.memory();
            transactionDepth++;
            try {
                T result = mutation.get();
                WorkflowCheckpoint after = checkpoint();
                if (!after.equals(before)) {
                    if (store.supportsOwnership()) {
                        store.updateOwned(after.withRevision(revision + 1), revision, lease, clock.millis());
                    } else {
                        store.update(after.withRevision(revision + 1), revision);
                    }
                    revision++;
                }
                return result;
            } catch (RuntimeException failure) {
                restoreScheduling(before);
                context.rollback(memory);
                if (failure instanceof WorkflowCheckpointException persistence) {
                    if (persistence.getCode() == ErrorCode.WORKFLOW_OWNERSHIP_LOST) {
                        ownershipLost = true;
                        throw failure;
                    }
                    storageFailed = true;
                    status = Status.FAILED;
                    errorCode = persistence.getCode().getCode();
                    error = persistence.getMessage();
                    context.storageFault();
                    try {
                        releaseOwner();
                    } catch (RuntimeException unavailable) {
                        log.warn("Cannot release workflow owner after a storage fault for {}: {}", context.getRunId(), unavailable.getMessage());
                    }
                    ownershipLost = true;
                }
                throw failure;
            } finally {
                transactionDepth--;
                if ((status == Status.PAUSED || status == Status.RECOVERY_REQUIRED || status.terminal()) && !advancing) {
                    releaseOwner();
                }
            }
        }
    }

    private void mutate(Runnable mutation) {
        transition(() -> {
            mutation.run();
            return null;
        });
    }

    void restore(WorkflowCheckpoint saved, Clock clock) {
        synchronized (context) {
            restoreScheduling(saved);
            if (parallel.enabled()) {
                parallelPlan = WorkflowParallelPlan.compile(graph);
            }
            context.restore(saved.context(), graph, clock, saved.formatVersion());
        }
    }

    private void restoreScheduling(WorkflowCheckpoint saved) {
        revision = saved.revision();
        status = saved.status();
        outputs = JsonSnapshot.copy(saved.outputs());
        errorCode = saved.errorCode();
        error = saved.error();
        pending.clear();
        pending.addAll(saved.pending());
        issued.clear();
        issued.putAll(saved.issued());
        consumed.clear();
        consumed.addAll(saved.consumed());
        passedBreakpoints.clear();
        passedBreakpoints.addAll(saved.passedBreakpoints());
        scheduler.restore(saved.scheduler());
        currentToken = saved.currentToken();
        currentExecutionId = saved.currentExecutionId();
        breakpointExecutionId = saved.breakpointExecutionId();
        endReached = saved.endReached();
        recovery = saved.recovery() == null ? WorkflowRecovery.empty() : saved.recovery();
        parallel = saved.parallel() == null ? WorkflowParallelState.serial() : saved.parallel();
    }

    void enableParallel() {
        parallelPlan = WorkflowParallelPlan.compile(graph);
        parallel = new WorkflowParallelState(true, null);
        context.attach(this);
    }

    boolean hasBatch() {
        synchronized (context) {
            return parallel.batch() != null;
        }
    }

    List<WorkflowParallelState.Branch> waitingBranches() {
        synchronized (context) {
            if (status != Status.RUNNING || parallel.batch() == null) {
                return List.of();
            }
            return parallel.batch().branches().stream().filter(branch -> !branch.arrived()).toList();
        }
    }

    private WorkflowParallelState.Branch branchForActivation(String activationId) {
        var batch = parallel.batch();
        return batch == null ? null : batch.branches().stream()
                .filter(branch -> branch.token().id().equals(activationId)).findFirst().orElse(null);
    }

    private WorkflowParallelState.Branch branchForExecution(String executionId) {
        var batch = parallel.batch();
        return batch == null || executionId == null ? null : batch.branches().stream()
                .filter(branch -> executionId.equals(branch.executionId())).findFirst().orElse(null);
    }

    boolean isBranchExecution(String executionId) {
        return branchForExecution(executionId) != null;
    }

    WorkflowParallelState.Frame branchFrame(String activationId) {
        var branch = branchForActivation(activationId);
        return branch == null ? null : parallel.batch().baseline().overlay(branch.writes());
    }

    boolean writeBranch(NodeExecutionScope scope, Map<String, Object> outputs) {
        var branch = branchForExecution(scope.getExecutionId());
        if (branch == null) {
            return false;
        }
        setBatch(parallel.batch().replace(branch.write(scope.node().getId(), scope.getExecutionId(), outputs)));
        return true;
    }

    void routeFailed(String executionId, NodeCustomException failure) {
        var branch = branchForExecution(executionId);
        if (branch == null) {
            fail(failure);
            return;
        }
        setBatch(parallel.batch().replace(branch.failed(failure.getCode(), failure.getMessage())));
    }

    NodeCustomException parallelFailure() {
        synchronized (context) {
            if (parallel.batch() == null) {
                return null;
            }
            return parallel.batch().branches().stream().map(WorkflowParallelState.Branch::failure)
                    .filter(failure -> failure != null).findFirst()
                    .map(failure -> new NodeCustomException(failure.code(), failure.message())).orElse(null);
        }
    }

    private void setBatch(WorkflowParallelState.Batch batch) {
        parallel = new WorkflowParallelState(true, batch);
    }

    boolean reserveBranch(Token token, NodeActivation activation) {
        var branch = branchForActivation(token.id());
        if (branch == null || branch.arrived()) {
            throw new IllegalStateException("Parallel token is not waiting in its branch");
        }
        if (consumed.add(token.id())) {
            scheduler.select(List.of(token));
        }
        setBatch(parallel.batch().replace(branch.reserve(activation.executionId())));
        return checkBreakpoint(activation);
    }

    boolean dispatchBranch(String executionId, ExecutorService workers, Runnable task, Future<NodeActivation> future) {
        synchronized (context) {
            if (status != Status.RUNNING || ownershipLost) {
                return false;
            }
            workers.execute(task);
            branchCalls.put(executionId, future);
            return true;
        }
    }

    void branchCallFinished(String executionId) {
        synchronized (context) {
            branchCalls.remove(executionId);
        }
    }

    void interruptBranchCalls() {
        List<Future<NodeActivation>> calls;
        synchronized (context) {
            calls = List.copyOf(branchCalls.values());
            branchCalls.clear();
        }
        calls.forEach(call -> call.cancel(true));
    }

    void recoveryOptions(WorkflowRecovery.Options options) {
        if (options != null && !graph.nodeIds().containsAll(options.safeRetryNodes())) {
            throw new NodeCustomException(ErrorCode.PARAM_ERROR, "Safe retry policy references an unknown node");
        }
        recovery = new WorkflowRecovery(options, List.of());
    }

    void recoverActive() {
        mutate(() -> {
            boolean pausing = status == Status.PAUSING;
            if (status != Status.RUNNING && !pausing) {
                return;
            }
            context.event(WorkflowRunEvent.Type.RUN_TAKEN_OVER, null, Map.of("ownerId", ownerId, "epoch", ownerEpoch()));
            List<WorkflowRecovery.Incident> incidents = new ArrayList<>(recovery.incidents());
            boolean unresolved = false;
            for (NodeActivation execution : context.executions()) {
                if (execution.status() != NodeActivation.Status.RUNNING) {
                    continue;
                }
                NodeActivation.Attempt last = execution.attempts().isEmpty() ? null : execution.attempts().getLast();
                WorkflowRecovery.Incident incident = new WorkflowRecovery.Incident(UUID.randomUUID().toString(), execution.executionId(),
                        last == null ? null : last.attemptId(), execution.generation(), clock.millis(), last == null ? null : last.status(), null, 0, false);
                context.interrupted(execution.executionId());
                NodeExecutionScope scope = context.scope(execution.executionId());
                if (parallelFailure() == null && recovery.options().safeRetryNodes().contains(execution.nodeId()) && scope.remainingAttempts() > 0) {
                    WorkflowRecovery.Request retry = new WorkflowRecovery.Request(incident.incidentId(), WorkflowRecovery.Action.RETRY,
                            Map.of(), null, null, 0);
                    scope.retry(0);
                    incident = incident.resolve(retry, clock.millis(), true);
                    context.event(WorkflowRunEvent.Type.RECOVERY_RESOLVED, scope, Map.of("action", "RETRY", "automatic", true));
                } else {
                    unresolved = true;
                    context.event(WorkflowRunEvent.Type.RECOVERY_REQUIRED, scope,
                            Map.of("incidentId", incident.incidentId(), "remainingAttempts", scope.remainingAttempts()));
                }
                incidents.add(incident);
            }
            recovery = new WorkflowRecovery(recovery.options(), incidents);
            status = unresolved ? Status.RECOVERY_REQUIRED : pausing ? Status.PAUSED : Status.RUNNING;
            context.allowDispatch(status == Status.RUNNING);
        });
    }

    void resolve(String executionId, WorkflowRecovery.Request request, Consumer<NodeActivation> route) {
        mutate(() -> {
            if (request == null || request.incidentId() == null || request.action() == null) {
                throw new NodeCustomException(ErrorCode.PARAM_ERROR, "Recovery incidentId and action are required");
            }
            List<WorkflowRecovery.Incident> incidents = new ArrayList<>(recovery.incidents());
            int index = -1;
            for (int i = 0; i < incidents.size(); i++) {
                if (incidents.get(i).incidentId().equals(request.incidentId()) && incidents.get(i).executionId().equals(executionId)) {
                    index = i;
                    break;
                }
            }
            if (index < 0) {
                throw new NodeCustomException(ErrorCode.PARAM_ERROR, "Unknown recovery incident for this execution");
            }
            WorkflowRecovery.Incident incident = incidents.get(index);
            if (incident.resolution() != null) {
                if (!incident.resolution().equals(request)) {
                    throw new NodeCustomException(ErrorCode.WORKFLOW_INVALID_RUN_STATE, "Incident already resolved with a different action or result");
                }
                return;
            }
            if (status != Status.RECOVERY_REQUIRED || tokenFor(executionId) == null) {
                throw new NodeCustomException(ErrorCode.WORKFLOW_INVALID_RUN_STATE, "Run is not waiting for this interrupted execution");
            }
            NodeExecutionScope scope = context.scope(executionId);
            if (request.action() == WorkflowRecovery.Action.RETRY) {
                if (!request.outputs().isEmpty() || request.rawOutput() != null || request.selectedHandle() != null) {
                    throw new NodeCustomException(ErrorCode.PARAM_ERROR, "RETRY does not accept confirmed outputs");
                }
                scope.retry(request.additionalAttempts());
            } else {
                if (request.additionalAttempts() != 0) {
                    throw new NodeCustomException(ErrorCode.PARAM_ERROR, "COMPLETE does not grant retry allowance");
                }
                NodeRunResult confirmed = new NodeRunResult();
                confirmed.setInputs(scope.inputs());
                confirmed.setOutputs(request.outputs());
                confirmed.setRawOutput(request.rawOutput());
                confirmed.setSelectedHandle(request.selectedHandle());
                confirmed.setStatus(NodeExecStatusEnum.SUCCESS);
                context.confirm(scope, confirmed);
                route.accept(context.execution(executionId));
                completedStep(executionId);
            }
            incidents.set(index, incident.resolve(request, clock.millis(), false));
            recovery = new WorkflowRecovery(recovery.options(), incidents);
            status = incidents.stream().anyMatch(item -> item.resolution() == null) ? Status.RECOVERY_REQUIRED : Status.PAUSED;
            context.allowDispatch(false);
            context.event(WorkflowRunEvent.Type.RECOVERY_RESOLVED, scope,
                    Map.of("incidentId", incident.incidentId(), "action", request.action().name(), "automatic", false));
        });
    }

    Token tokenFor(String executionId) {
        var branch = branchForExecution(executionId);
        return branch != null ? branch.token() : executionId.equals(currentExecutionId) ? currentToken : null;
    }

    public Map<String, Object> outputs() {
        synchronized (context) {
            return outputs;
        }
    }

    public Integer errorCode() {
        synchronized (context) {
            return errorCode;
        }
    }

    public String error() {
        synchronized (context) {
            return error;
        }
    }

    public List<Token> pending() {
        synchronized (context) {
            return List.copyOf(pending);
        }
    }

    public Set<String> consumedTokenIds() {
        synchronized (context) {
            return Set.copyOf(consumed);
        }
    }

    public List<Token> arrivals(String activationId) {
        synchronized (context) {
            return scheduler.arrivals(activationId);
        }
    }

    public void replay(Token token) {
        mutate(() -> {
            if (token == null || !token.equals(issued.get(token.id()))) {
                throw new NodeCustomException(ErrorCode.WORKFLOW_ROUTING_ERROR, "Only an issued control token can be replayed");
            }
            if (!status.terminal()) {
                if (branchForActivation(token.id()) == null) {
                    pending.addLast(token);
                }
            }
        });
    }

    public void pause() {
        List<Future<NodeActivation>> queued = transition(() -> {
            if (status != Status.RUNNING) {
                return List.of();
            }
            status = Status.PAUSING;
            context.allowDispatch(false);
            context.event(WorkflowRunEvent.Type.RUN_PAUSING, null, Map.of());
            List<Future<NodeActivation>> ready = new ArrayList<>();
            branchCalls.forEach((id, call) -> {
                if (context.execution(id).status() == NodeActivation.Status.READY) {
                    ready.add(call);
                }
            });
            if (dispatched != null && currentExecutionId != null
                    && context.execution(currentExecutionId).status() == NodeActivation.Status.READY) {
                ready.add(dispatched);
            }
            settlePause();
            return ready;
        });
        queued.forEach(call -> call.cancel(false));
    }

    public void resume() {
        mutate(() -> {
            if (status == Status.RUNNING) {
                return;
            }
            if (status != Status.PAUSED) {
                if (status == Status.RECOVERY_REQUIRED) {
                    throw new NodeCustomException(ErrorCode.WORKFLOW_RECOVERY_REQUIRED, "Resolve the interrupted execution using COMPLETE or RETRY before resume");
                }
                throw new NodeCustomException(ErrorCode.WORKFLOW_INVALID_RUN_STATE, "Only a confirmed PAUSED run can resume");
            }
            if (!context.withinDeadline()) {
                fail(new NodeCustomException(ErrorCode.WORKFLOW_BUDGET_EXCEEDED, "Workflow duration exceeded"));
                return;
            }
            if (breakpointExecutionId != null) {
                passedBreakpoints.add(tokenFor(breakpointExecutionId).id());
                breakpointExecutionId = null;
            }
            status = Status.RUNNING;
            context.allowDispatch(true);
            context.event(WorkflowRunEvent.Type.RUN_RESUMED, null, Map.of());
        });
    }

    public void cancel() {
        Future<NodeActivation> invocation = transition(() -> {
            if (status.terminal()) {
                return null;
            }
            status = Status.CANCELLED;
            context.terminate();
            pending.clear();
            currentToken = null;
            breakpointExecutionId = null;
            context.event(WorkflowRunEvent.Type.RUN_CANCELLED, null, Map.of());
            return dispatched;
        });
        if (invocation != null) {
            invocation.cancel(true);
        }
        interruptBranchCalls();
    }

    public WorkflowRunSnapshot snapshot() {
        if (status == Status.PAUSING && !activeView && !ownershipLost) {
            mutate(this::settlePause);
        }
        synchronized (context) {
            List<NodeActivation> executions = context.executions();
            Map<String, List<Token>> sources = new LinkedHashMap<>();
            executions.forEach(execution -> sources.put(execution.activationId(), scheduler.arrivals(execution.activationId())));
            return new WorkflowRunSnapshot(context.getRunId(), context.getFlowId(), context.getChatId(), status,
                    startedAt, deadline, limits, outputs, errorCode, error, context.variables(), executions,
                    List.copyOf(pending), currentToken, Map.copyOf(sources), breakpoints, breakpointExecutionId,
                    context.physicalAttempts(), context.lastEventSequence(), revision, graph.definitionHash(), WorkflowCheckpoint.FORMAT_VERSION,
                    recovery, lease, ownershipLost, parallel, WorkflowCheckpoint.IMPLEMENTATION);
        }
    }

    WorkflowGraph graph() {
        return graph;
    }

    boolean beginAdvance() {
        synchronized (context) {
            if (ownershipLost || activeView || (status != Status.RUNNING && status != Status.PAUSING) || advancing) {
                return false;
            }
            advancing = true;
            return true;
        }
    }

    void endAdvance() {
        if (ownershipLost) {
            synchronized (context) {
                dispatched = null;
                advancing = false;
            }
            return;
        }
        mutate(() -> {
            dispatched = null;
            advancing = false;
            settlePause();
        });
    }

    Token next() {
        synchronized (context) {
            if (status != Status.RUNNING) {
                return null;
            }
            if (currentToken != null) {
                return currentToken;
            }
            pending.removeIf(token -> consumed.contains(token.id()));
            if (pending.isEmpty()) {
                return null;
            }
            WorkflowTokenScheduler.Selection selected = scheduler.select(List.copyOf(pending));
            selected.arrivals().forEach(token -> consumed.add(token.id()));
            pending.removeIf(token -> consumed.contains(token.id()));
            currentToken = selected.token();
            return currentToken;
        }
    }

    boolean beforeDispatch(NodeActivation activation) {
        synchronized (context) {
            currentExecutionId = activation.executionId();
            return checkBreakpoint(activation);
        }
    }

    private boolean checkBreakpoint(NodeActivation activation) {
        if (status != Status.RUNNING) {
            return false;
        }
        if (breakpoints.contains(activation.nodeId()) && !passedBreakpoints.contains(activation.activationId())) {
            breakpointExecutionId = activation.executionId();
            context.event(WorkflowRunEvent.Type.BREAKPOINT_REACHED, activation.executionId(), activation.activationId(),
                    activation.nodeId(), Map.of("activationNo", activation.activationNo()));
            pause();
            return false;
        }
        return true;
    }

    Future<NodeActivation> dispatch(ExecutorService workers, Callable<NodeActivation> invocation) {
        synchronized (context) {
            if (status != Status.RUNNING) {
                return null;
            }
            dispatched = workers.submit(invocation);
            return dispatched;
        }
    }

    boolean pausedDispatch(String executionId) {
        synchronized (context) {
            return (status == Status.PAUSING || status == Status.PAUSED) && executionId != null
                    && context.execution(executionId).status() == NodeActivation.Status.READY;
        }
    }

    void completedStep() {
        synchronized (context) {
            currentToken = null;
            currentExecutionId = null;
        }
    }

    void completedStep(String executionId) {
        if (executionId.equals(currentExecutionId)) {
            completedStep();
        }
    }

    void issue(String nodeId, String sourceExecutionId, Integer edgeIndex) {
        synchronized (context) {
            Token token = new Token(UUID.randomUUID().toString(), nodeId, sourceExecutionId, edgeIndex);
            scheduler.register(token);
            issued.put(token.id(), token);
            pending.addLast(token);
        }
    }

    void issueSuccessors(Token source, String executionId, List<WorkflowGraph.Transition> edges) {
        synchronized (context) {
            if (status.terminal()) {
                return;
            }
            context.event(WorkflowRunEvent.Type.SUCCESSORS_SELECTED, executionId, source.id(), source.targetNodeId(),
                    Map.of("edgeIndexes", edges.stream().map(WorkflowGraph.Transition::edgeIndex).toList()));
            var tokens = edges.stream().map(edge -> successor(source, executionId, edge)).toList();
            var branch = branchForExecution(executionId);
            if (branch != null) {
                if (tokens.size() != 1) {
                    throw new IllegalStateException("Compiled parallel branch must select exactly one successor");
                }
                advanceBranch(branch, tokens.getFirst());
                return;
            }
            var region = parallelPlan == null ? null : parallelPlan.regions().get(WorkflowParallelPlan.indexes(edges));
            if (region == null) {
                pending.addAll(tokens);
                return;
            }
            String batchId = source.id();
            var branches = tokens.stream().map(token -> new WorkflowParallelState.Branch(token.edgeIndex(), token, null,
                    region.join().equals(token.targetNodeId()), WorkflowParallelState.Frame.empty(), null)).toList();
            setBatch(new WorkflowParallelState.Batch(batchId, executionId, region.join(),
                    context.frame(source.id()).without(region.members()), branches));
            context.event(WorkflowRunEvent.Type.PARALLEL_STARTED, executionId, source.id(), source.targetNodeId(),
                    Map.of("batchId", batchId, "joinNodeId", region.join(), "branches", WorkflowParallelPlan.indexes(edges)));
            branches.stream().filter(WorkflowParallelState.Branch::arrived).forEach(this::recordArrival);
        }
    }

    private Token successor(Token source, String executionId, WorkflowGraph.Transition edge) {
        Token token = new Token(UUID.randomUUID().toString(), edge.target(), executionId, edge.edgeIndex());
        scheduler.registerSuccessor(token, source);
        issued.put(token.id(), token);
        return token;
    }

    private void advanceBranch(WorkflowParallelState.Branch branch, Token successor) {
        var batch = parallel.batch();
        var updated = branch.advance(successor, batch.joinNodeId().equals(successor.targetNodeId()));
        batch = batch.replace(updated);
        setBatch(batch);
        if (!updated.arrived()) {
            return;
        }
        recordArrival(updated);
        if (batch.branches().stream().allMatch(WorkflowParallelState.Branch::arrived)) {
            var region = parallelPlan.regions().get(batch.branches().stream().map(WorkflowParallelState.Branch::edgeIndex).toList());
            context.mergeBranches(region.members(), batch.branches());
            batch.branches().forEach(arrival -> pending.addLast(arrival.token()));
            context.event(WorkflowRunEvent.Type.PARALLEL_JOINED, null,
                    Map.of("batchId", batch.id(), "joinNodeId", batch.joinNodeId(),
                            "arrivals", batch.branches().stream().map(arrival -> arrival.token().id()).toList()));
            setBatch(null);
        }
    }

    private void recordArrival(WorkflowParallelState.Branch branch) {
        context.event(WorkflowRunEvent.Type.PARALLEL_ARRIVED, null,
                Map.of("batchId", parallel.batch().id(), "branch", branch.edgeIndex(), "tokenId", branch.token().id()));
    }

    void reachedEnd(NodeRunResult result) {
        synchronized (context) {
            if (!status.terminal()) {
                endReached = true;
                outputs = JsonSnapshot.copy(result.getOutputs());
            }
        }
    }

    void finishIfIdle(boolean hasPendingExecutions, int physicalAttempts) {
        mutate(() -> {
            pending.removeIf(token -> consumed.contains(token.id()));
            if (status != Status.RUNNING || currentToken != null || parallel.batch() != null
                    || !pending.isEmpty() || hasPendingExecutions || physicalAttempts != 0) {
                return;
            }
            if (endReached) {
                status = Status.SUCCEEDED;
                context.allowDispatch(false);
                context.event(WorkflowRunEvent.Type.RUN_SUCCEEDED, null, Map.of());
            } else {
                fail(new NodeCustomException(ErrorCode.WORKFLOW_CONTROL_FLOW_STALLED, "No runnable work remains before END"));
            }
        });
    }

    void fail(NodeCustomException failure) {
        mutate(() -> {
            if (status.terminal()) {
                return;
            }
            status = Status.FAILED;
            errorCode = failure.getCode();
            error = failure.getMessage();
            context.terminate();
            pending.clear();
            currentToken = null;
            breakpointExecutionId = null;
            Map<String, Object> failureData = new LinkedHashMap<>();
            failureData.put("code", errorCode);
            failureData.put("message", error);
            context.event(WorkflowRunEvent.Type.RUN_FAILED, null, failureData);
        });
    }

    private void settlePause() {
        if (status == Status.PAUSING && !advancing && !context.hasRunningExecution() && context.physicalAttempts() == 0) {
            status = Status.PAUSED;
            context.event(WorkflowRunEvent.Type.RUN_PAUSED, currentExecutionId,
                    currentToken == null ? null : currentToken.id(), currentToken == null ? null : currentToken.targetNodeId(), Map.of());
        }
    }

    public enum Status {
        RUNNING, PAUSING, PAUSED, RECOVERY_REQUIRED, SUCCEEDED, FAILED, CANCELLED;

        public boolean terminal() {
            return this == SUCCEEDED || this == FAILED || this == CANCELLED;
        }
    }

    public record Token(String id, String targetNodeId, String sourceExecutionId, Integer edgeIndex) {
    }
}
