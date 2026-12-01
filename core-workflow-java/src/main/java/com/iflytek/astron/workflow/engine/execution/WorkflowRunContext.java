package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.engine.VariablePool;
import com.iflytek.astron.workflow.engine.constants.NodeExecStatusEnum;
import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.integration.model.LlmChatHistory;
import com.iflytek.astron.workflow.engine.integration.model.LlmChatHistory.ChatItem;
import com.iflytek.astron.workflow.engine.node.callback.WorkflowMsgCallback;
import com.iflytek.astron.workflow.engine.util.FlowUtil;
import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import lombok.Getter;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.time.Clock;
import java.util.function.Supplier;

/**
 * 一次工作流运行（run）的状态账本：变量池、节点执行记录、激活计数、对话历史、超时窗口与事件出口。
 *
 * <p>每个 run 独占一个实例，替代全局/静态状态，保证同一 JVM 内多个工作流并发互不干扰。
 * 本类不含业务逻辑，只做状态存取与生命周期编排；几乎所有方法都以自身为锁，使状态变更串行化。
 */
public final class WorkflowRunContext {
    // 运行标识：日志、指标、幂等键都基于它
    @Getter
    private final String runId;
    @Getter
    private final String flowId;
    // 会话标识：LLM 多轮历史按它累积，可跨多次 run 共享
    @Getter
    private final String chatId;
    @Getter
    private final String sid;
    // 变量池：nodeId -> 节点输出；节点执行时只读快照，成功后才回写
    private final VariablePool variables = new VariablePool();
    // 节点事件/流式消息的投递出口
    private final WorkflowMsgCallback callback;
    // executionId -> 执行作用域
    private final Map<String, NodeExecutionScope> executions = new ConcurrentHashMap<>();
    // 按注册顺序保存作用域，让 executions() 输出稳定顺序
    private final List<NodeExecutionScope> executionOrder = new ArrayList<>();
    // activationId（即令牌 ID）-> executionId：同一令牌重放时复用同一作用域
    private final Map<String, String> activations = new LinkedHashMap<>();
    // nodeId -> 已激活次数，用于单节点/全局预算校验
    private final Map<String, Integer> activationCounts = new LinkedHashMap<>();
    // nodeId -> 最近一次成功执行的 ID，用于追溯入参取自哪次执行
    private final Map<String, String> lastExecutions = new LinkedHashMap<>();
    // nodeId -> 该节点的 LLM 对话历史
    private final Map<String, List<ChatItem>> histories;
    private final Set<String> runningExecutions = new LinkedHashSet<>();
    // 正在真实执行的调用数（含每次重试），用于判断 run 是否真的空闲
    private final AtomicInteger physicalAttempts = new AtomicInteger();
    // run 的截止时间与时钟（时钟可注入，便于测试超时）
    private volatile long executionDeadline = Long.MAX_VALUE;
    private volatile Clock executionClock = Clock.systemUTC();
    private boolean dispatchAllowed = true;
    private volatile boolean resultsAllowed = true;
    private final List<WorkflowRunEvent> events = new ArrayList<>();
    private WorkflowGraphRun owner;
    private final Map<String, List<ChatItem>> committedHistories = new LinkedHashMap<>();

    // 初始变量作为「已产出的变量快照」建立；历史从该 chatId 的持久层快照拷入
    public WorkflowRunContext(String runId, String flowId, String chatId, VariablePool initialVariables,
                              WorkflowMsgCallback callback) {
        this(runId, flowId, chatId, initialVariables, callback, FlowUtil.genSid());
    }

    WorkflowRunContext(String runId, String flowId, String chatId, VariablePool initialVariables,
                       WorkflowMsgCallback callback, String sid) {
        this.runId = Objects.requireNonNull(runId);
        this.flowId = Objects.requireNonNull(flowId);
        this.chatId = Objects.requireNonNull(chatId);
        this.callback = Objects.requireNonNull(callback);
        this.sid = Objects.requireNonNull(sid);
        variables.restore(initialVariables.snapshot());
        histories = new LinkedHashMap<>(LlmChatHistory.snapshot(chatId));
    }

    void attach(WorkflowGraphRun owner) {
        this.owner = owner;
    }

    boolean deferredCompletion() {
        return owner != null;
    }

    <T> T transition(Supplier<T> action) {
        if (owner != null) {
            return owner.transition(action);
        }
        synchronized (this) {
            return action.get();
        }
    }

    synchronized void storageFault() {
        dispatchAllowed = false;
        resultsAllowed = false;
    }

    synchronized WorkflowCheckpoint.Context checkpoint() {
        return new WorkflowCheckpoint.Context(sid, variables(), histories(), executionOrder.stream().map(NodeExecutionScope::checkpoint).toList(),
                Map.copyOf(activationCounts), Map.copyOf(lastExecutions), executionOrder.stream().map(NodeExecutionScope::getExecutionId)
                        .filter(runningExecutions::contains).findFirst().orElse(null),
                dispatchAllowed, resultsAllowed, List.copyOf(events));
    }

    synchronized Memory memory() {
        Map<String, NodeExecutionScope.Memory> scopes = new LinkedHashMap<>();
        executionOrder.forEach(scope -> scopes.put(scope.getExecutionId(), scope.memory()));
        return new Memory(checkpoint(), List.copyOf(executionOrder), scopes, LlmChatHistory.copyHistories(committedHistories));
    }

    synchronized void rollback(Memory memory) {
        executions.clear();
        executionOrder.clear();
        activations.clear();
        for (NodeExecutionScope scope : memory.scopes()) {
            scope.rollback(memory.states().get(scope.getExecutionId()));
            executions.put(scope.getExecutionId(), scope);
            executionOrder.add(scope);
            activations.put(scope.getActivationId(), scope.getExecutionId());
        }
        restoreValues(memory.state());
        committedHistories.clear();
        committedHistories.putAll(LlmChatHistory.copyHistories(memory.committedHistories()));
    }

    synchronized void restore(WorkflowCheckpoint.Context saved, WorkflowGraph graph, Clock clock, int version) {
        executions.clear();
        executionOrder.clear();
        activations.clear();
        for (WorkflowCheckpoint.Activation activation : saved.executions()) {
            NodeExecutionScope scope = NodeExecutionScope.restore(this, graph.node(activation.nodeId()), activation, clock, version);
            executions.put(scope.getExecutionId(), scope);
            executionOrder.add(scope);
            activations.put(scope.getActivationId(), scope.getExecutionId());
        }
        restoreValues(saved);
    }

    private void restoreValues(WorkflowCheckpoint.Context saved) {
        variables.restore(saved.variables());
        histories.clear();
        histories.putAll(LlmChatHistory.copyHistories(saved.histories()));
        activationCounts.clear();
        activationCounts.putAll(saved.activationCounts());
        lastExecutions.clear();
        lastExecutions.putAll(saved.lastExecutions());
        runningExecutions.clear();
        executionOrder.stream().filter(scope -> scope.status() == NodeActivation.Status.RUNNING)
                .forEach(scope -> runningExecutions.add(scope.getExecutionId()));
        dispatchAllowed = saved.dispatchAllowed();
        resultsAllowed = saved.resultsAllowed();
        events.clear();
        events.addAll(saved.events());
    }

    void publishCommittedHistories() {
        Map<String, List<ChatItem>> accepted;
        synchronized (this) {
            accepted = LlmChatHistory.copyHistories(committedHistories);
            committedHistories.clear();
        }
        accepted.forEach((nodeId, history) -> {
            if (owner == null || owner.ownershipValid()) {
                LlmChatHistory.restore(chatId, nodeId, history);
            }
        });
    }

    synchronized void completeStaged(String executionId) {
        NodeExecutionScope scope = scope(executionId);
        scope.completeStaged();
    }

    record Memory(WorkflowCheckpoint.Context state, List<NodeExecutionScope> scopes,
                  Map<String, NodeExecutionScope.Memory> states, Map<String, List<ChatItem>> committedHistories) {
    }

    // 返回不可变快照，调用方无法改到内部变量池
    public synchronized Map<String, Map<String, Object>> variables() {
        return variables.snapshot();
    }

    synchronized WorkflowParallelState.Frame frame(String activationId) {
        WorkflowParallelState.Frame branch = owner == null ? null : owner.branchFrame(activationId);
        return branch == null ? new WorkflowParallelState.Frame(variables(), lastExecutions) : branch;
    }

    synchronized void mergeBranches(Set<String> members, List<WorkflowParallelState.Branch> branches) {
        var merged = new WorkflowParallelState.Frame(variables(), lastExecutions).without(members);
        for (WorkflowParallelState.Branch branch : branches) {
            merged = merged.overlay(branch.writes());
        }
        variables.restore(merged.variables());
        lastExecutions.clear();
        lastExecutions.putAll(merged.producers());
    }

    // 按激活顺序返回全部执行快照
    public synchronized List<NodeActivation> executions() {
        return executionOrder.stream().map(NodeExecutionScope::snapshot).toList();
    }

    // 单个执行的快照；未知 ID 直接抛异常
    public synchronized NodeActivation execution(String executionId) {
        return scope(executionId).snapshot();
    }

    // 全部节点的历史快照（深拷贝）
    public synchronized Map<String, List<ChatItem>> histories() {
        return LlmChatHistory.copyHistories(histories);
    }

    public int physicalAttempts() {
        return physicalAttempts.get();
    }

    // 预算校验用的计数器：全局激活次数 / 指定节点的激活次数
    public synchronized int activationCount() {
        return executions.size();
    }

    public synchronized int activationCount(String nodeId) {
        return activationCounts.getOrDefault(nodeId, 0);
    }

    // 是否还有处于 READY/RUNNING 的节点执行
    public synchronized boolean hasPendingExecutions() {
        return executionOrder.stream().anyMatch(scope -> scope.status() == NodeActivation.Status.READY
                || scope.status() == NodeActivation.Status.RUNNING);
    }

    void setExecutionDeadline(long deadline, Clock clock) {
        executionClock = Objects.requireNonNull(clock);
        executionDeadline = deadline;
    }

    // 是否仍在 run 的时间窗口内（节点执行期间会反复检查）
    boolean executionAllowed() {
        return resultsAllowed && withinDeadline() && (owner == null || owner.ownershipValid());
    }

    boolean withinDeadline() {
        return executionClock.millis() < executionDeadline;
    }

    long ownerEpoch() {
        return owner == null ? 0 : owner.ownerEpoch();
    }

    synchronized void interrupted(String executionId) {
        scope(executionId).interrupt();
        runningExecutions.remove(executionId);
        dispatchAllowed = false;
    }

    synchronized void allowDispatch(boolean allowed) {
        dispatchAllowed = allowed;
    }

    synchronized boolean hasRunningExecution() {
        return !runningExecutions.isEmpty();
    }

    synchronized void terminate() {
        dispatchAllowed = false;
        resultsAllowed = false;
        executionOrder.forEach(scope -> cancel(scope.getExecutionId()));
    }

    public synchronized List<WorkflowRunEvent> events(long after, int limit) {
        if (after < 0 || limit < 1 || limit > 1000) {
            throw new NodeCustomException(ErrorCode.PARAM_ERROR, "Invalid event cursor or limit");
        }
        return events.stream().filter(event -> event.sequence() > after).limit(limit).toList();
    }

    synchronized long lastEventSequence() {
        return events.size();
    }

    synchronized void event(WorkflowRunEvent.Type type, NodeExecutionScope scope, Map<String, Object> data) {
        event(type, scope == null ? null : scope.getExecutionId(), scope == null ? null : scope.getActivationId(),
                scope == null ? null : scope.node().getId(), data);
    }

    synchronized void event(WorkflowRunEvent.Type type, String executionId, String activationId, String nodeId,
                             Map<String, Object> data) {
        events.add(new WorkflowRunEvent(events.size() + 1L, executionClock.millis(), type, runId,
                executionId, activationId, nodeId, data));
    }

    // 取消指定执行：标记作用域取消，若它正占用执行位则一并释放
    public synchronized void cancel(String executionId) {
        NodeExecutionScope scope = scope(executionId);
        NodeActivation.Status previous = scope.status();
        scope.cancel();
        if (scope.status() != previous) {
            event(WorkflowRunEvent.Type.NODE_CANCELLED, scope, Map.of());
        }
        runningExecutions.remove(executionId);
    }

    // 按 activationId（令牌 ID）查回已存在的执行作用域，用于重放时去重
    synchronized NodeExecutionScope activation(String activationId) {
        String executionId = activations.get(activationId);
        return executionId == null ? null : scope(executionId);
    }

    // 节点激活序号自增，返回本次是该节点的第几次激活
    synchronized int nextActivation(String nodeId) {
        return activationCounts.merge(nodeId, 1, Integer::sum);
    }

    // 登记新创建的执行作用域
    synchronized void register(NodeExecutionScope scope) {
        executions.put(scope.getExecutionId(), scope);
        executionOrder.add(scope);
        activations.put(scope.getActivationId(), scope.getExecutionId());
        event(WorkflowRunEvent.Type.NODE_READY, scope, Map.of());
    }

    synchronized NodeExecutionScope scope(String executionId) {
        NodeExecutionScope scope = executions.get(executionId);
        if (scope == null) {
            throw new IllegalArgumentException("Unknown node execution: " + executionId);
        }
        return scope;
    }

    // READY -> RUNNING：抢占执行位，保证同一 run 同时只有一个节点在跑
    synchronized boolean claim(NodeExecutionScope scope) {
        if (!dispatchAllowed || !executionAllowed() || scope.status() != NodeActivation.Status.READY) {
            return false;
        }
        if (!runningExecutions.isEmpty() && (owner == null || !owner.isBranchExecution(scope.getExecutionId()))) {
            throw new IllegalStateException("Run already has an active node execution");
        }
        runningExecutions.add(scope.getExecutionId());
        scope.start();
        event(WorkflowRunEvent.Type.NODE_RUNNING, scope, Map.of());
        return true;
    }

    /**
     * 提交一次节点执行的结果：成功（或带提示信息的错误码）才回写变量池，
     * 并更新该节点的最近执行 ID 与对话历史，最后释放执行位。
     */
    synchronized void complete(NodeExecutionScope scope, NodeRunResult result, List<ChatItem> history) {
        if (!scope.isActive()) {
            return;
        }
        applyComplete(scope, result, history);
    }

    synchronized void confirm(NodeExecutionScope scope, NodeRunResult result) {
        if (scope.status() != NodeActivation.Status.INTERRUPTED) {
            throw new NodeCustomException(ErrorCode.WORKFLOW_INVALID_RUN_STATE, "Only an interrupted execution can be confirmed");
        }
        applyComplete(scope, result, null);
    }

    private void applyComplete(NodeExecutionScope scope, NodeRunResult result, List<ChatItem> history) {
        NodeRunResult committed = scope.complete(result);
        if (committed.getStatus() == null || committed.getStatus().isSuccess()
                || committed.getStatus() == NodeExecStatusEnum.ERR_CODE_MSG) {
            if (owner == null || !owner.writeBranch(scope, committed.getOutputs())) {
                variables.replaceNodeOutputs(scope.node().getId(), committed.getOutputs());
                lastExecutions.put(scope.node().getId(), scope.getExecutionId());
            }
        }
        if (history != null) {
            histories.put(scope.node().getId(), LlmChatHistory.copyHistory(history));
            if (deferredCompletion()) {
                committedHistories.put(scope.node().getId(), LlmChatHistory.copyHistory(history));
            } else {
                LlmChatHistory.restore(getChatId(), scope.node().getId(), history);
            }
        }
        runningExecutions.remove(scope.getExecutionId());
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("status", scope.status().name());
        data.put("selectedHandle", committed.getSelectedHandle());
        event(WorkflowRunEvent.Type.NODE_COMPLETED, scope, data);
    }

    // 指定节点的历史快照 / 最近一次成功执行的 ID
    synchronized List<ChatItem> history(String nodeId) {
        return LlmChatHistory.copyHistory(histories.getOrDefault(nodeId, List.of()));
    }

    synchronized String lastExecution(String nodeId) {
        return lastExecutions.get(nodeId);
    }

    WorkflowMsgCallback callback() {
        return callback;
    }

    // 在途物理调用计数：节点每次真实调用（含重试）前后增减，finishIfIdle 依赖它判断是否真空闲
    void enteredPhysicalAttempt() {
        physicalAttempts.incrementAndGet();
    }

    void exitedPhysicalAttempt() {
        physicalAttempts.decrementAndGet();
    }
}
