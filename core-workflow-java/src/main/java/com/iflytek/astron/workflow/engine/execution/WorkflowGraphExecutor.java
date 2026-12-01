package com.iflytek.astron.workflow.engine.execution;

import com.alibaba.fastjson2.JSON;
import com.iflytek.astron.workflow.engine.VariablePool;
import com.iflytek.astron.workflow.engine.constants.NodeExecStatusEnum;
import com.iflytek.astron.workflow.engine.constants.NodeTypeEnum;
import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.domain.chain.Node;
import com.iflytek.astron.workflow.engine.node.callback.WorkflowMsgCallback;
import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.locks.LockSupport;

/**
 * 工作流执行器：图执行的驱动者与对外门面。
 *
 * <p>负责编译图、创建 run（{@link WorkflowGraphRun} + {@link WorkflowRunContext}）、
 * 在自旋循环里不断调用 {@link #tick} 推进节点，直到 run 收敛为成功或失败，
 * 并通过 callback 上报工作流开始/结束与节点事件。
 */
@Slf4j
@Component
public final class WorkflowGraphExecutor implements AutoCloseable {
    private final NodeExecutionBridge bridge;
    private final WorkflowGraphCompiler compiler;
    // 未显式指定时使用的默认配额
    private final WorkflowExecutionLimits defaults;
    private final Clock clock;
    // 节点执行线程池：tick 线程负责调度，节点实际跑在这里
    private final ExecutorService workers;
    private final String ownerId = UUID.randomUUID().toString();
    private final Set<WorkflowGraphRun> ownedRuns = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService heartbeats = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon(true).name("workflow-lease").factory());
    private final long leaseDuration;

    @Autowired
    public WorkflowGraphExecutor(NodeExecutionBridge bridge,
                                 @Value("${workflow.control-flow.max-node-activations:100}") int maxNodeActivations,
                                 @Value("${workflow.control-flow.max-total-activations:10000}") int maxTotalActivations,
                                 @Value("${workflow.control-flow.max-duration-ms:300000}") long maxDurationMs,
                                 @Value("${workflow.control-flow.lease-duration-ms:15000}") long leaseDuration) {
        this(bridge, new WorkflowExecutionLimits(maxNodeActivations, maxTotalActivations, maxDurationMs), Clock.systemUTC(),
                new ThreadPoolExecutor(4, 8, 60, TimeUnit.SECONDS, new ArrayBlockingQueue<>(256),
                        Thread.ofPlatform().daemon(true).name("workflow-node-", 0).factory(), new ThreadPoolExecutor.AbortPolicy()), leaseDuration);
    }

    public WorkflowGraphExecutor(NodeExecutionBridge bridge, WorkflowExecutionLimits defaults, Clock clock, ExecutorService workers) {
        this(bridge, defaults, clock, workers, 15000);
    }

    public WorkflowGraphExecutor(NodeExecutionBridge bridge, WorkflowExecutionLimits defaults, Clock clock, ExecutorService workers, long leaseDuration) {
        if (leaseDuration < 200) {
            throw new IllegalArgumentException("Lease duration must be at least 200 ms");
        }
        this.bridge = bridge;
        this.compiler = new WorkflowGraphCompiler(bridge);
        this.defaults = defaults;
        this.clock = clock;
        this.workers = workers;
        this.leaseDuration = leaseDuration;
        heartbeats.scheduleWithFixedDelay(() -> ownedRuns.forEach(WorkflowGraphRun::heartbeat), 50, 50, TimeUnit.MILLISECONDS);
    }

    // 仅编译/校验图，不启动运行；结果可缓存后重复 start
    public WorkflowGraph prepare(WorkflowDSL definition) {
        return compiler.compile(definition);
    }

    public WorkflowGraphRun start(WorkflowDSL definition, Map<String, Object> inputs, WorkflowMsgCallback callback,
                                  WorkflowExecutionLimits limits) {
        return start(prepare(definition), inputs, callback, limits);
    }

    public WorkflowGraphRun start(WorkflowDSL definition, Map<String, Object> inputs, WorkflowMsgCallback callback,
                                  WorkflowExecutionLimits limits, Set<String> breakpoints) {
        return start(prepare(definition), inputs, callback, limits, breakpoints);
    }

    /**
     * 创建一个 run：准备初始变量（START 节点的入参）、确定 chatId、计算截止时间。
     * 只建状态，不推进。
     */
    public WorkflowGraphRun start(WorkflowGraph graph, Map<String, Object> inputs, WorkflowMsgCallback callback,
                                  WorkflowExecutionLimits limits) {
        return start(graph, inputs, callback, limits, Set.of());
    }

    public WorkflowGraphRun start(WorkflowGraph graph, Map<String, Object> inputs, WorkflowMsgCallback callback,
                                  WorkflowExecutionLimits limits, Set<String> breakpoints) {
        WorkflowExecutionLimits selected = limits == null ? defaults : limits;
        String runId = UUID.randomUUID().toString();
        // 图未指定会话时，用 runId 兜底，保证历史能落在一个独立会话里
        String chatId = graph.chatId() == null || graph.chatId().isBlank() ? runId : graph.chatId();
        VariablePool initial = new VariablePool();
        // 运行入参视为 START 节点的输出，后续节点通过引用它的字段取值
        initial.replaceNodeOutputs(graph.startNodeId(), inputs == null ? Map.of() : inputs);
        WorkflowRunContext context = new WorkflowRunContext(runId, graph.flowId(), chatId, initial, callback);
        long startedAt = clock.millis();
        long deadline;
        try {
            deadline = Math.addExact(startedAt, selected.maxDurationMs());
        } catch (ArithmeticException overflow) {
            deadline = Long.MAX_VALUE;
        }
        context.setExecutionDeadline(deadline, clock);
        return new WorkflowGraphRun(graph, context, selected, startedAt, deadline, breakpoints);
    }

    public WorkflowGraphRun start(WorkflowGraph graph, Map<String, Object> inputs, WorkflowMsgCallback callback,
                                  WorkflowExecutionLimits limits, Set<String> breakpoints, WorkflowCheckpointStore store) {
        return start(graph, inputs, callback, limits, breakpoints, store, null);
    }

    public WorkflowGraphRun start(WorkflowGraph graph, Map<String, Object> inputs, WorkflowMsgCallback callback,
                                  WorkflowExecutionLimits limits, Set<String> breakpoints, WorkflowCheckpointStore store,
                                  WorkflowRecovery.Options recovery) {
        return start(graph, inputs, callback, limits, breakpoints, store, recovery, false);
    }

    public WorkflowGraphRun start(WorkflowGraph graph, Map<String, Object> inputs, WorkflowMsgCallback callback,
                                  WorkflowExecutionLimits limits, Set<String> breakpoints, WorkflowCheckpointStore store,
                                  WorkflowRecovery.Options recovery, boolean parallel) {
        WorkflowGraphRun run = start(graph, inputs, callback, limits, breakpoints);
        if (parallel) {
            run.enableParallel();
        }
        run.recoveryOptions(recovery);
        if (store != null) {
            run.configureOwner(ownerId, clock, leaseDuration);
            run.attach(store, true);
            ownedRuns.add(run);
        }
        return run;
    }

    public WorkflowGraphRun restore(WorkflowCheckpoint saved, WorkflowMsgCallback callback, WorkflowCheckpointStore store) {
        WorkflowCheckpointCodec.validate(saved);
        if (saved.status() != WorkflowGraphRun.Status.PAUSED && saved.status() != WorkflowGraphRun.Status.RECOVERY_REQUIRED && !saved.status().terminal()) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_RECOVERY_NOT_SUPPORTED,
                    "Only confirmed PAUSED or terminal checkpoints can be restored; active calls require P5 recovery");
        }
        return load(saved, callback, store, false);
    }

    public WorkflowGraphRun observe(WorkflowCheckpoint saved, WorkflowMsgCallback callback, WorkflowCheckpointStore store) {
        return load(saved, callback, store, true);
    }

    public WorkflowGraphRun recover(String runId, WorkflowMsgCallback callback, WorkflowCheckpointStore store) {
        if (!store.supportsOwnership()) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_RECOVERY_NOT_SUPPORTED, "Active recovery requires an ownership-capable store");
        }
        WorkflowLease.Owned owned = store.acquire(runId, ownerId, clock.millis(), leaseDuration);
        try {
            WorkflowGraphRun run = load(owned.checkpoint(), callback, store, false);
            run.acceptLease(owned.lease());
            run.recoverActive();
            return run;
        } catch (RuntimeException failure) {
            store.release(runId, owned.lease());
            throw failure;
        }
    }

    public void resolve(WorkflowGraphRun run, String executionId, WorkflowRecovery.Request request) {
        run.resolve(executionId, request, activation -> route(run, run.tokenFor(executionId), run.graph().node(activation.nodeId()), activation));
    }

    public Set<String> recoverableRunIds(WorkflowCheckpointStore store) {
        return store.recoverableRunIds(clock.millis());
    }

    private WorkflowGraphRun load(WorkflowCheckpoint saved, WorkflowMsgCallback callback, WorkflowCheckpointStore store, boolean activeView) {
        WorkflowCheckpointCodec.validate(saved);
        WorkflowGraph graph = prepare(JSON.parseObject(saved.definitionJson(), WorkflowDSL.class)).withDefinition(saved.definitionJson());
        WorkflowCheckpointValidator.validate(saved, graph);
        VariablePool variables = new VariablePool();
        variables.restore(saved.context().variables());
        String chatId = graph.chatId() == null || graph.chatId().isBlank() ? saved.runId() : graph.chatId();
        WorkflowRunContext context = new WorkflowRunContext(saved.runId(), graph.flowId(), chatId, variables, callback, saved.context().sid());
        context.setExecutionDeadline(saved.deadline(), clock);
        WorkflowGraphRun run = new WorkflowGraphRun(graph, context, saved.limits(), saved.startedAt(), saved.deadline(), saved.breakpoints());
        run.restore(saved, clock);
        run.configureOwner(ownerId, clock, leaseDuration);
        run.attach(store, false);
        run.activeView(activeView && (saved.status() == WorkflowGraphRun.Status.RUNNING || saved.status() == WorkflowGraphRun.Status.PAUSING));
        ownedRuns.add(run);
        return run;
    }

    /**
     * 一站式执行：创建 run、推进到结束、把结果通过 callback 上报。
     */
    public WorkflowGraphRun execute(WorkflowDSL definition, Map<String, Object> inputs, WorkflowMsgCallback callback,
                                    WorkflowExecutionLimits limits) {
        WorkflowGraphRun run = start(definition, inputs, callback, limits);
        try {
            callback.onWorkflowStart();
            runToCompletion(run);
            if (!run.status().terminal()) {
                return run;
            }
            NodeRunResult result = new NodeRunResult();
            result.setOutputs(run.outputs());
            if (run.status() == WorkflowGraphRun.Status.FAILED) {
                result.setError(new NodeCustomException(run.errorCode(), run.error()));
            }
            callback.onWorkflowEnd(result);
            return run;
        } finally {
            if (run.status().terminal()) {
                callback.finished();
            }
        }
    }

    /**
     * 自旋推进直到 run 离开 RUNNING：每次 tick 若没推进（无活可干或被其他线程占用）就短暂让出。
     */
    public void runToCompletion(WorkflowGraphRun run) {
        while (!run.ownershipLost() && (run.status() == WorkflowGraphRun.Status.RUNNING || run.status() == WorkflowGraphRun.Status.PAUSING)) {
            if (!tick(run)) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
            }
            if (Thread.currentThread().isInterrupted() && (run.status() == WorkflowGraphRun.Status.RUNNING
                    || run.status() == WorkflowGraphRun.Status.PAUSING)) {
                run.fail(new NodeCustomException(ErrorCode.INTERRUPTED_ERROR, "Workflow caller interrupted"));
                break;
            }
        }
    }

    /**
     * 推进 run 一步：取一条控制令牌 -> 执行对应节点 -> 发放后继令牌。
     *
     * @return true 表示确实消费了一条令牌并执行了一个节点；false 表示本次没有推进
     *         （run 已结束、没有待办令牌、已有线程在推进，或本次推进失败并把 run 置为 FAILED）
     */
    public boolean tick(WorkflowGraphRun run) {
        if (!run.beginAdvance()) {
            return false;
        }
        String executionId = null;
        Future<NodeActivation> future = null;
        try {
            checkDuration(run);
            if (run.hasBatch()) {
                return advanceBatch(run);
            }
            WorkflowRunContext context = run.getContext();
            Prepared prepared = run.transition(() -> {
                WorkflowGraphRun.Token token = run.next();
                if (token == null) {
                    run.finishIfIdle(context.hasPendingExecutions(), context.physicalAttempts());
                    return null;
                }
                Node node = run.graph().node(token.targetNodeId());
                NodeActivation activation = prepareActivation(run, token, node);
                boolean allowed = run.beforeDispatch(activation);
                checkDuration(run);
                return new Prepared(token, node, activation.executionId(), allowed);
            });
            if (prepared == null || !prepared.allowed()) {
                return false;
            }
            executionId = prepared.executionId();
            future = run.dispatch(workers, () -> bridge.execute(context, prepared.executionId()));
            if (future == null) {
                return false;
            }
            NodeActivation completed = future.get(remaining(run), TimeUnit.MILLISECONDS);
            checkDuration(run);
            if (context.deferredCompletion()) {
                return commit(run, prepared, completed);
            }
            synchronized (context) {
                if (run.status().terminal() || completed.status() == NodeActivation.Status.READY) {
                    return false;
                }
                route(run, prepared.token(), prepared.node(), completed);
                run.completedStep();
                run.finishIfIdle(context.hasPendingExecutions(), context.physicalAttempts());
            }
            return true;
        } catch (WorkflowCheckpointException persistence) {
            throw persistence;
        } catch (TimeoutException timeout) {
            stop(run, executionId, future);
            run.fail(new NodeCustomException(ErrorCode.WORKFLOW_BUDGET_EXCEEDED, "Workflow duration exceeded"));
        } catch (InterruptedException interrupted) {
            stop(run, executionId, future);
            Thread.currentThread().interrupt();
            run.fail(new NodeCustomException(ErrorCode.INTERRUPTED_ERROR, "Workflow caller interrupted"));
        } catch (NodeCustomException failure) {
            stop(run, executionId, future);
            run.fail(failure);
        } catch (RejectedExecutionException rejected) {
            stop(run, executionId, future);
            run.fail(new NodeCustomException(ErrorCode.WORKFLOW_EXECUTION_ERROR, "Node executor capacity exhausted"));
        } catch (CancellationException cancelled) {
            if (!run.pausedDispatch(executionId)) {
                stop(run, executionId, future);
                run.fail(new NodeCustomException(ErrorCode.INTERRUPTED_ERROR, "Node dispatch cancelled"));
            }
        } catch (ExecutionException failure) {
            Throwable cause = failure.getCause() == null ? failure : failure.getCause();
            if (cause instanceof WorkflowCheckpointException persistence) {
                throw persistence;
            }
            stop(run, executionId, future);
            run.fail(cause instanceof NodeCustomException custom ? custom
                    : new NodeCustomException(ErrorCode.WORKFLOW_EXECUTION_ERROR, cause.getMessage()));
        } catch (RuntimeException failure) {
            stop(run, executionId, future);
            log.error("Cannot advance workflow run {}", run.getContext().getRunId(), failure);
            run.fail(new NodeCustomException(ErrorCode.WORKFLOW_EXECUTION_ERROR, failure.getMessage()));
        } finally {
            if (future != null && future.isCancelled() && workers instanceof ThreadPoolExecutor pool && future instanceof Runnable task) {
                pool.remove(task);
            }
            run.endAdvance();
        }
        return false;
    }

    private NodeActivation prepareActivation(WorkflowGraphRun run, WorkflowGraphRun.Token token, Node node) {
        WorkflowRunContext context = run.getContext();
        if (context.activation(token.id()) == null && (context.activationCount() >= run.getLimits().maxTotalActivations()
                || context.activationCount(node.getId()) >= run.getLimits().maxNodeActivations())) {
            throw new NodeCustomException(ErrorCode.WORKFLOW_BUDGET_EXCEEDED, "Node activation limit exceeded at " + node.getId());
        }
        return bridge.prepare(context, token.id(), node);
    }

    private boolean commit(WorkflowGraphRun run, Prepared prepared, NodeActivation completed) {
        WorkflowRunContext context = run.getContext();
        boolean accepted = run.transition(() -> {
            if (run.status().terminal() || completed.status() == NodeActivation.Status.READY) {
                return false;
            }
            checkDuration(run);
            context.completeStaged(prepared.executionId());
            NodeActivation committed = context.execution(prepared.executionId());
            if (committed.result() == null) {
                throw new NodeCustomException(ErrorCode.WORKFLOW_BUDGET_EXCEEDED, "Workflow duration exceeded before commit");
            }
            try {
                route(run, prepared.token(), prepared.node(), committed);
                run.completedStep(prepared.executionId());
            } catch (NodeCustomException failure) {
                run.routeFailed(prepared.executionId(), failure);
            }
            return true;
        });
        if (accepted) {
            context.publishCommittedHistories();
            context.scope(prepared.executionId()).publishTerminals();
            run.finishIfIdle(context.hasPendingExecutions(), context.physicalAttempts());
        }
        return accepted;
    }

    private boolean advanceBatch(WorkflowGraphRun run) throws InterruptedException, ExecutionException, TimeoutException {
        NodeCustomException previousFailure = run.parallelFailure();
        if (previousFailure != null) {
            run.fail(previousFailure);
            return false;
        }
        BlockingQueue<BranchCall> completed = new LinkedBlockingQueue<>();
        int submitted = 0;
        boolean advanced = false;
        try {
            int capacity = workers instanceof ThreadPoolExecutor pool ? Math.max(1, pool.getCorePoolSize()) : 8;
            for (var branch : run.waitingBranches().stream().limit(capacity).toList()) {
                Prepared prepared = run.transition(() -> {
                    if (run.status() != WorkflowGraphRun.Status.RUNNING) {
                        return null;
                    }
                    checkDuration(run);
                    var token = branch.token();
                    Node node = run.graph().node(token.targetNodeId());
                    NodeActivation activation = prepareActivation(run, token, node);
                    return new Prepared(token, node, activation.executionId(), run.reserveBranch(token, activation));
                });
                if (prepared == null || !prepared.allowed()) {
                    break;
                }
                BranchCall task = new BranchCall(prepared, completed, run.getContext());
                if (!run.dispatchBranch(prepared.executionId(), workers, task, task)) {
                    break;
                }
                submitted++;
            }
            for (int i = 0; i < submitted && !run.status().terminal(); i++) {
                BranchCall task = completed.poll(remaining(run), TimeUnit.MILLISECONDS);
                if (task == null) {
                    throw new TimeoutException("Workflow duration exceeded while waiting for parallel branches");
                }
                run.branchCallFinished(task.prepared.executionId());
                try {
                    advanced |= commit(run, task.prepared, task.get());
                } catch (CancellationException cancelled) {
                    if (!run.pausedDispatch(task.prepared.executionId()) && !run.status().terminal()) {
                        throw cancelled;
                    }
                }
            }
            NodeCustomException failure = run.parallelFailure();
            if (failure != null) {
                run.fail(failure);
            }
            return advanced;
        } finally {
            run.interruptBranchCalls();
        }
    }

    private final class BranchCall extends FutureTask<NodeActivation> {
        private final Prepared prepared;
        private final BlockingQueue<BranchCall> completed;

        private BranchCall(Prepared prepared, BlockingQueue<BranchCall> completed, WorkflowRunContext context) {
            super(() -> bridge.execute(context, prepared.executionId()));
            this.prepared = prepared;
            this.completed = completed;
        }

        @Override
        protected void done() {
            completed.add(this);
            if (isCancelled() && workers instanceof ThreadPoolExecutor pool) {
                pool.remove(this);
            }
        }
    }

    private record Prepared(WorkflowGraphRun.Token token, Node node, String executionId, boolean allowed) {
    }

    // 根据节点执行结果决定后继：成功走正常出边，失败走失败分支，END 则记录最终输出
    private void route(WorkflowGraphRun run, WorkflowGraphRun.Token token, Node node, NodeActivation activation) {
        NodeRunResult result = activation.result();
        if (activation.status() == NodeActivation.Status.CANCELLED || result == null) {
            throw new NodeCustomException(ErrorCode.INTERRUPTED_ERROR, "Node execution did not complete: " + node.getId());
        }
        NodeExecStatusEnum status = result.getStatus();
        boolean failedRoute = status == NodeExecStatusEnum.ERR_FAIL_CONDITION;
        if (status != NodeExecStatusEnum.SUCCESS && status != NodeExecStatusEnum.ERR_CODE_MSG && !failedRoute) {
            throw result.getError() == null ? new NodeCustomException(ErrorCode.WORKFLOW_EXECUTION_ERROR,
                    "Unsupported or unhandled node outcome: " + status) : result.getError();
        }
        if (node.getNodeType() == NodeTypeEnum.END) {
            if (failedRoute) {
                throw result.getError() == null ? new NodeCustomException(ErrorCode.WORKFLOW_EXECUTION_ERROR) : result.getError();
            }
            run.reachedEnd(result);
            return;
        }
        List<WorkflowGraph.Transition> candidates = run.graph().outgoing(node.getId()).stream()
                .filter(edge -> edge.failure() == failedRoute).toList();
        if (!failedRoute && node.getNodeType() == NodeTypeEnum.IF_ELSE) {
            candidates = candidates.stream().filter(edge -> edge.handle().equals(result.getSelectedHandle())).toList();
            if (candidates.isEmpty()) {
                throw new NodeCustomException(ErrorCode.WORKFLOW_ROUTING_ERROR, "IF_ELSE did not select a declared outlet: " + node.getId());
            }
        }
        if (failedRoute && candidates.isEmpty()) {
            throw result.getError() == null ? new NodeCustomException(ErrorCode.WORKFLOW_EXECUTION_ERROR, "Unhandled node failure") : result.getError();
        }
        if (candidates.isEmpty()) {
            throw new NodeCustomException(ErrorCode.WORKFLOW_CONTROL_FLOW_STALLED, "No successor selected at " + node.getId());
        }
        run.issueSuccessors(token, activation.executionId(), candidates);
    }

    // 取消本次执行：先标记作用域不可再产生副作用，再中断工作线程
    private void stop(WorkflowGraphRun run, String executionId, Future<?> future) {
        try {
            if (executionId != null) {
                run.getContext().transition(() -> {
                    run.getContext().cancel(executionId);
                    return null;
                });
            }
        } finally {
            if (future != null) {
                future.cancel(true);
            }
        }
    }

    private void checkDuration(WorkflowGraphRun run) {
        if (clock.millis() >= run.getDeadline()) {
            throw new NodeCustomException(ErrorCode.WORKFLOW_BUDGET_EXCEEDED, "Workflow duration exceeded");
        }
    }

    // 距离 run 截止还剩多少毫秒（至少 1，且顺带做一次超时校验）
    private long remaining(WorkflowGraphRun run) {
        checkDuration(run);
        return Math.max(1, run.getDeadline() - clock.millis());
    }

    // 关闭线程池并取消尚未开始的任务
    @Override
    public void close() {
        heartbeats.shutdownNow();
        ownedRuns.forEach(WorkflowGraphRun::abandon);
        ownedRuns.clear();
        for (Runnable pending : workers.shutdownNow()) {
            if (pending instanceof Future<?> future) {
                future.cancel(false);
            }
        }
    }
}
