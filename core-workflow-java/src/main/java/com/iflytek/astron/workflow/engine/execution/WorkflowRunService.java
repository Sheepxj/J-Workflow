package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.engine.constants.EndNodeOutputModeEnum;
import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.node.StreamCallback;
import com.iflytek.astron.workflow.engine.node.callback.WorkflowMsgCallback;
import com.iflytek.astron.workflow.engine.util.FlowUtil;
import com.iflytek.astron.workflow.engine.util.WorkflowStreamVirtualThreadExecutor;
import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import com.iflytek.astron.workflow.exception.WorkflowOverloadedException;
import com.iflytek.astron.workflow.flow.service.WorkflowService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

@Slf4j
@Service
public final class WorkflowRunService implements AutoCloseable {
    private final WorkflowGraphExecutor executor;
    private final WorkflowService definitions;
    private final WorkflowStreamVirtualThreadExecutor streams;
    private final ExecutorService drivers;
    private final WorkflowCheckpointStore store;
    private final Map<String, ManagedRun> runs = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ScheduledExecutorService recoveryScanner = Executors.newSingleThreadScheduledExecutor(
            Thread.ofPlatform().daemon(true).name("workflow-recovery").factory());

    public WorkflowRunService(WorkflowGraphExecutor executor, WorkflowService definitions,
                               WorkflowStreamVirtualThreadExecutor streams) {
        this(executor, definitions, streams, drivers(), new InMemoryWorkflowCheckpointStore());
    }

    @Autowired
    public WorkflowRunService(WorkflowGraphExecutor executor, WorkflowService definitions,
                               WorkflowStreamVirtualThreadExecutor streams, ObjectProvider<WorkflowCheckpointStore> stores) {
        this(executor, definitions, streams, drivers(), stores.getIfAvailable(InMemoryWorkflowCheckpointStore::new));
    }

    public WorkflowRunService(WorkflowGraphExecutor executor, WorkflowService definitions,
                               WorkflowStreamVirtualThreadExecutor streams, ExecutorService drivers) {
        this(executor, definitions, streams, drivers, new InMemoryWorkflowCheckpointStore());
    }

    public WorkflowRunService(WorkflowGraphExecutor executor, WorkflowService definitions,
                               WorkflowStreamVirtualThreadExecutor streams, ExecutorService drivers, WorkflowCheckpointStore store) {
        this.executor = executor;
        this.definitions = definitions;
        this.streams = streams;
        this.drivers = drivers;
        this.store = store;
        recoveryScanner.scheduleWithFixedDelay(this::scanRecoverable, 100, 1000, TimeUnit.MILLISECONDS);
    }

    private static ExecutorService drivers() {
        return new ThreadPoolExecutor(2, 8, 60, TimeUnit.SECONDS, new ArrayBlockingQueue<>(256),
                Thread.ofPlatform().daemon(true).name("workflow-run-", 0).factory(), new ThreadPoolExecutor.AbortPolicy());
    }

    public String start(WorkflowDSL definition, String flowId, String chatId, Map<String, Object> inputs,
                         WorkflowExecutionLimits limits, Set<String> breakpoints) {
        return start(definition, flowId, chatId, inputs, limits, breakpoints, null);
    }

    public String start(WorkflowDSL definition, String flowId, String chatId, Map<String, Object> inputs,
                         WorkflowExecutionLimits limits, Set<String> breakpoints, WorkflowRecovery.Options recovery) {
        return start(definition, flowId, chatId, inputs, limits, breakpoints, recovery, false);
    }

    public String start(WorkflowDSL definition, String flowId, String chatId, Map<String, Object> inputs,
                         WorkflowExecutionLimits limits, Set<String> breakpoints, WorkflowRecovery.Options recovery, boolean parallel) {
        boolean reference = flowId != null && !flowId.isBlank();
        if ((definition != null) == reference) {
            throw new NodeCustomException(ErrorCode.PARAM_ERROR, "Provide either the original definition or flowId");
        }
        WorkflowDSL selected = reference ? loadDefinition(flowId) : definition;
        if (chatId != null) {
            selected = new WorkflowDSL(selected.getFlowId(), chatId, selected.getNodes(), selected.getEdges());
        }
        return start(selected, inputs, limits, breakpoints, (type, data) -> { }, recovery, parallel);
    }

    public String start(WorkflowDSL definition, Map<String, Object> inputs, WorkflowExecutionLimits limits,
                         Set<String> breakpoints, StreamCallback observer) {
        return start(definition, inputs, limits, breakpoints, observer, null);
    }

    public String start(WorkflowDSL definition, Map<String, Object> inputs, WorkflowExecutionLimits limits,
                         Set<String> breakpoints, StreamCallback observer, WorkflowRecovery.Options recovery) {
        return start(definition, inputs, limits, breakpoints, observer, recovery, false);
    }

    public String start(WorkflowDSL definition, Map<String, Object> inputs, WorkflowExecutionLimits limits,
                         Set<String> breakpoints, StreamCallback observer, WorkflowRecovery.Options recovery, boolean parallel) {
        return launch(definition, inputs, limits, breakpoints, observer, recovery, parallel).run.getContext().getRunId();
    }

    public StreamingRun startStreaming(String flowId, String chatId, Map<String, Object> inputs, StreamCallback observer) {
        WorkflowDSL stored = loadDefinition(flowId);
        WorkflowDSL definition = new WorkflowDSL(stored.getFlowId(), chatId, stored.getNodes(), stored.getEdges());
        ManagedRun managed = launch(definition, inputs, null, Set.of(), observer, null, false);
        return new StreamingRun(managed.run.getContext().getRunId(), managed.completion.minimalCompletionStage());
    }

    private WorkflowDSL loadDefinition(String flowId) {
        try {
            return definitions.getWorkflowDSL(flowId);
        } catch (IllegalArgumentException missing) {
            throw new NodeCustomException(ErrorCode.FLOW_NOT_FOUND_ERROR, missing.getMessage());
        }
    }

    private ManagedRun launch(WorkflowDSL definition, Map<String, Object> inputs, WorkflowExecutionLimits limits,
                              Set<String> breakpoints, StreamCallback observer, WorkflowRecovery.Options recovery, boolean parallel) {
        if (closed.get()) {
            throw new WorkflowOverloadedException(new RejectedExecutionException("Run service is closed"));
        }
        WorkflowGraph graph = executor.prepare(definition);
        Object configuredMode = graph.endNodeDefinition().getData().getNodeParam().get("outputMode");
        EndNodeOutputModeEnum mode = configuredMode instanceof Number number && number.intValue() == 1
                ? EndNodeOutputModeEnum.VARIABLE_MODE : EndNodeOutputModeEnum.DIRECT_MODE;
        WorkflowMsgCallback callback = new WorkflowMsgCallback(FlowUtil.genWorkflowId(graph.flowId()), observer, mode,
                new ArrayBlockingQueue<>(1024), new ConcurrentLinkedQueue<>(), streams);
        ManagedRun managed = null;
        try {
            WorkflowGraphRun run = executor.start(graph, inputs, callback, limits, breakpoints, store, recovery, parallel);
            managed = new ManagedRun(run, callback);
            runs.put(run.getContext().getRunId(), managed);
            schedule(managed);
            return managed;
        } catch (RuntimeException failure) {
            if (managed != null) {
                runs.remove(managed.run.getContext().getRunId(), managed);
            }
            callback.abort();
            throw failure;
        }
    }

    public WorkflowRunSnapshot get(String runId) {
        return find(runId).run.snapshot();
    }

    public List<WorkflowRunEvent> events(String runId, long after, int limit) {
        return find(runId).run.getContext().events(after, limit);
    }

    public void pause(String runId) {
        find(runId).run.pause();
    }

    public void resume(String runId) {
        ManagedRun managed = find(runId);
        managed.run.resume();
        schedule(managed);
    }

    public void cancel(String runId) {
        ManagedRun managed = find(runId);
        managed.run.cancel();
        schedule(managed);
    }

    public void resolve(String runId, String executionId, WorkflowRecovery.Request request) {
        executor.resolve(find(runId).run, executionId, request);
    }

    public WorkflowRunSnapshot recover(String runId) {
        ManagedRun managed = restore(store.get(runId), true);
        ManagedRun previous = runs.put(runId, managed);
        if (previous != null) {
            previous.callback.abort();
            previous.completion.completeExceptionally(new NodeCustomException(ErrorCode.WORKFLOW_OWNERSHIP_LOST,
                    "Workflow taken over. Query the run for its current status"));
        }
        if (managed.run.status() == WorkflowGraphRun.Status.RUNNING || managed.run.status() == WorkflowGraphRun.Status.PAUSING) {
            schedule(managed);
        }
        return managed.run.snapshot();
    }

    public void scanRecoverable() {
        if (closed.get()) {
            return;
        }
        try {
            for (String runId : executor.recoverableRunIds(store)) {
                try {
                    recover(runId);
                } catch (WorkflowCheckpointException conflict) {
                    if (conflict.getCode() != ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT) {
                        log.warn("Cannot recover workflow run {}: {}", runId, conflict.getMessage());
                    }
                }
            }
        } catch (RuntimeException failure) {
            log.warn("Cannot scan workflow recovery candidates: {}", failure.getMessage());
        }
    }

    private ManagedRun find(String runId) {
        AtomicReference<ManagedRun> displaced = new AtomicReference<>();
        ManagedRun found = runs.compute(runId, (key, current) -> {
            WorkflowCheckpoint saved = store.get(key);
            if (current != null && !current.run.ownershipLost()
                    && (current.driving || current.run.snapshot().revision() == saved.revision())) {
                return current;
            }
            ManagedRun restored = restore(saved);
            displaced.set(current);
            return restored;
        });
        ManagedRun previous = displaced.get();
        if (previous != null) {
            previous.callback.abort();
            previous.completion.completeExceptionally(new NodeCustomException(ErrorCode.WORKFLOW_OWNERSHIP_LOST,
                    "Workflow ownership changed. Query the run for its current status"));
        }
        return found;
    }

    private ManagedRun restore(WorkflowCheckpoint saved) {
        return restore(saved, false);
    }

    private ManagedRun restore(WorkflowCheckpoint saved, boolean recover) {
        WorkflowMsgCallback callback = new WorkflowMsgCallback(saved.context().sid(), (type, data) -> { },
                EndNodeOutputModeEnum.VARIABLE_MODE, new ArrayBlockingQueue<>(1024), new ConcurrentLinkedQueue<>(), streams);
        try {
            WorkflowGraphRun run = recover ? executor.recover(saved.runId(), callback, store) : executor.observe(saved, callback, store);
            ManagedRun managed = new ManagedRun(run, callback);
            managed.started = true;
            managed.finalized = run.status().terminal();
            if (managed.finalized) {
                callback.abort();
            }
            return managed;
        } catch (RuntimeException failure) {
            callback.abort();
            throw failure;
        }
    }

    private void schedule(ManagedRun managed) {
        synchronized (managed) {
            if (managed.driving || managed.finalized || !managed.run.canDrive()) {
                return;
            }
            managed.driving = true;
        }
        try {
            drivers.execute(() -> drive(managed));
        } catch (RejectedExecutionException rejected) {
            synchronized (managed) {
                managed.driving = false;
                managed.finalized = true;
            }
            managed.run.fail(new NodeCustomException(ErrorCode.WORKFLOW_EXECUTION_ERROR, "Run executor capacity exhausted"));
            managed.callback.abort();
            throw new WorkflowOverloadedException(rejected);
        }
    }

    private void drive(ManagedRun managed) {
        boolean startFrame;
        synchronized (managed) {
            startFrame = !managed.started;
            managed.started = true;
        }
        try {
            if (startFrame) {
                managed.callback.onWorkflowStart();
            }
            executor.runToCompletion(managed.run);
        } catch (WorkflowCheckpointException failure) {
            log.error("Workflow checkpoint failed for run {}", managed.run.getContext().getRunId(), failure);
        } catch (RuntimeException failure) {
            log.error("Cannot drive workflow run {}", managed.run.getContext().getRunId(), failure);
            managed.run.fail(new NodeCustomException(ErrorCode.WORKFLOW_EXECUTION_ERROR, failure.getMessage()));
        } finally {
            boolean finish;
            synchronized (managed) {
                finish = managed.run.status().terminal() && !managed.run.ownershipLost() && !managed.finalized;
                managed.finalized |= finish;
                managed.driving = false;
            }
            if (finish) {
                finish(managed);
            } else if (managed.run.ownershipLost()) {
                managed.callback.abort();
                managed.completion.completeExceptionally(new NodeCustomException(ErrorCode.WORKFLOW_OWNERSHIP_LOST,
                        "Workflow ownership or storage became unavailable. Query the run for its current status"));
            } else if (managed.run.canDrive() && (managed.run.status() == WorkflowGraphRun.Status.RUNNING || managed.run.status() == WorkflowGraphRun.Status.PAUSING)) {
                schedule(managed);
            }
        }
    }

    private void finish(ManagedRun managed) {
        NodeRunResult result = new NodeRunResult();
        result.setOutputs(managed.run.outputs());
        if (managed.run.status() == WorkflowGraphRun.Status.FAILED) {
            result.setError(new NodeCustomException(managed.run.errorCode(), managed.run.error()));
        } else if (managed.run.status() == WorkflowGraphRun.Status.CANCELLED) {
            result.setError(new NodeCustomException(ErrorCode.INTERRUPTED_ERROR, "Workflow cancelled"));
        }
        try {
            managed.callback.onWorkflowEnd(result);
        } finally {
            try {
                managed.callback.finished();
            } finally {
                if (result.getError() == null) {
                    managed.completion.complete(null);
                } else {
                    managed.completion.completeExceptionally(result.getError());
                }
            }
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        recoveryScanner.shutdownNow();
        runs.values().forEach(managed -> {
            if (managed.run.canDrive() && managed.run.status() != WorkflowGraphRun.Status.PAUSED
                    && managed.run.status() != WorkflowGraphRun.Status.RECOVERY_REQUIRED && !managed.run.status().terminal()) {
                managed.run.cancel();
            }
            managed.callback.abort();
            managed.completion.completeExceptionally(new NodeCustomException(ErrorCode.INTERRUPTED_ERROR, "Workflow service closed"));
        });
        drivers.shutdownNow();
    }

    private static final class ManagedRun {
        private final WorkflowGraphRun run;
        private final WorkflowMsgCallback callback;
        private final CompletableFuture<Void> completion = new CompletableFuture<>();
        private boolean driving;
        private boolean finalized;
        private boolean started;

        private ManagedRun(WorkflowGraphRun run, WorkflowMsgCallback callback) {
            this.run = run;
            this.callback = callback;
        }
    }

    public record StreamingRun(String runId, CompletionStage<Void> completion) {
    }
}
