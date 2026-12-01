package com.iflytek.astron.workflow.engine;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.alibaba.fastjson2.JSON;
import com.iflytek.astron.workflow.engine.constants.NodeExecStatusEnum;
import com.iflytek.astron.workflow.engine.constants.NodeTypeEnum;
import com.iflytek.astron.workflow.engine.constants.MsgTypeEnum;
import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.NodeState;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.domain.chain.Node;
import com.iflytek.astron.workflow.engine.domain.chain.NodeData;
import com.iflytek.astron.workflow.engine.domain.chain.Edge;
import com.iflytek.astron.workflow.engine.domain.chain.Value;
import com.iflytek.astron.workflow.engine.execution.InMemoryWorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.JdbcWorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.NodeActivation;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpoint;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointCodec;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointException;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.WorkflowExecutionLimits;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunEvent;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunService;
import com.iflytek.astron.workflow.engine.integration.model.LlmChatHistory;
import com.iflytek.astron.workflow.engine.metrics.WorkflowMetrics;
import com.iflytek.astron.workflow.engine.node.AbstractNodeExecutor;
import com.iflytek.astron.workflow.engine.node.impl.mock.MockNodeExecutor;
import com.iflytek.astron.workflow.engine.util.WorkflowStreamVirtualThreadExecutor;
import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.flow.service.WorkflowService;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

class WorkflowCheckpointRecoveryTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theSecondActivationAndItsReadySuccessorRestoreWithOriginalInputsIdsAndModelHistory(boolean jdbc) throws Exception {
        WorkflowCheckpointStore store = store(jdbc);
        WorkflowCheckpoint paused;
        try (WorkflowGraphTestSupport first = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = start(first, store, first.fixture("branch-cycle"), Set.of("if-else::check"));
            first.executor.runToCompletion(run);
            run.resume();
            first.executor.runToCompletion(run);
            paused = store.get(run.getContext().getRunId());
            assertEquals(WorkflowGraphRun.Status.PAUSED, paused.status());
            assertEquals(2, run.getContext().activationCount("spark-llm::generate"));
            assertEquals(5, paused.context().executions().size());
            assertTrue(paused.context().executions().getLast().attempts().isEmpty());
            assertEquals(2, paused.context().histories().get("spark-llm::generate").size());
        }
        try (WorkflowGraphTestSupport second = new WorkflowGraphTestSupport()) {
            second.responses("PASS");
            WorkflowGraphRun run = second.executor.restore(store.get(paused.runId()), second.callback, store);
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            assertFalse(second.executor.tick(run));
            assertEquals(paused.runId(), run.getContext().getRunId());
            assertEquals(paused.context().sid(), run.getContext().getSid());
            assertEquals(paused.deadline(), run.getDeadline());
            assertEquals(paused.startedAt(), run.getStartedAt());
            assertEquals(paused.revision(), run.snapshot().revision());
            assertEquals(paused.context().events(), run.getContext().events(0, 1000));
            assertEquals(paused.scheduler(), run.checkpoint().scheduler());
            assertEquals(paused.currentToken(), run.snapshot().currentToken());
            assertEquals(paused.context().executions().getLast().inputs(), run.getContext().executions().getLast().inputSnapshot());
            run.resume();
            second.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            assertEquals(1, second.modelCalls.get());
            assertEquals(paused.context().histories().get("spark-llm::generate"), second.requests.getFirst().getHistory());
            run.resume();
            second.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals("Result: PASS", run.outputs().get("content"));
            assertEquals(8, run.getContext().activationCount());
            assertEquals(paused.context().executions().stream().map(WorkflowCheckpoint.Activation::executionId).toList(),
                    run.getContext().executions().subList(0, 5).stream().map(NodeActivation::executionId).toList());
            assertEquals(1, run.getContext().activationCount("node-start::s"));
            assertEquals(1, run.getContext().execution(paused.currentExecutionId()).attempts().size());
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, store.get(paused.runId()).status());
            assertEquals(1, run.getContext().events(0, 1000).stream().filter(event -> event.type() == WorkflowRunEvent.Type.RUN_STARTED).count());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aReadyMergedActivationRestoresItsArrivalsAndReplayDeduplication(boolean jdbc) throws Exception {
        WorkflowCheckpointStore store = store(jdbc);
        WorkflowCheckpoint paused;
        try (WorkflowGraphTestSupport first = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = start(first, store, first.fixture("parallel-fork"), Set.of("mock::merge"));
            first.executor.runToCompletion(run);
            paused = store.get(run.getContext().getRunId());
            assertEquals(2, paused.scheduler().arrivals().get(paused.currentToken().id()).size());
        }
        try (WorkflowGraphTestSupport second = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = second.executor.restore(paused, second.callback, store);
            run.arrivals(paused.currentToken().id()).forEach(run::replay);
            run.resume();
            second.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals(5, run.getContext().activationCount());
            assertEquals(1, run.getContext().activationCount("mock::merge"));
            assertEquals(2, run.arrivals(paused.currentToken().id()).size());
            assertEquals(paused.currentExecutionId(), run.getContext().executions().get(3).executionId());
        }
    }

    @Test
    void aCommittedBranchChoiceAndFeedbackTraversalAreNotReevaluatedAfterRestore() throws Exception {
        WorkflowCheckpointStore store = store(true);
        WorkflowCheckpoint paused;
        try (WorkflowGraphTestSupport first = new WorkflowGraphTestSupport()) {
            WorkflowDSL definition = first.fixture("branch-cycle");
            WorkflowGraphRun run = start(first, store, definition, Set.of("spark-llm::generate"));
            first.executor.runToCompletion(run);
            run.resume();
            first.executor.runToCompletion(run);
            paused = store.get(run.getContext().getRunId());
            assertEquals(3, paused.context().executions().stream().filter(item -> item.status() != NodeActivation.Status.READY).count());
            WorkflowCheckpoint.Activation decision = paused.context().executions().get(2);
            assertEquals("branch_one_of::retry", decision.result().selectedHandle());
            assertTrue(paused.scheduler().traversals().get(paused.currentToken().id()).path().contains("node-start::s"));
            definition.findNodeById("if-else::check").getData().getNodeParam().clear();
            definition.findNodeById("node-end::e").getData().getNodeParam().put("template", "wrong");
        }
        try (WorkflowGraphTestSupport second = new WorkflowGraphTestSupport()) {
            second.responses("PASS");
            WorkflowGraphRun run = second.executor.restore(paused, second.callback, store);
            assertEquals(paused.definitionJson(), run.checkpoint().definitionJson());
            run.resume();
            second.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals("Result: PASS", run.outputs().get("content"));
            assertEquals(2, run.getContext().activationCount("if-else::check"));
            assertEquals(1, second.modelCalls.get());
            assertEquals(paused.passedBreakpoints().size() + 1, run.checkpoint().passedBreakpoints().size());
        }
    }

    @Test
    void theApplicationMapperCannotDropExplicitNullsFromVariablesOrFixedInputs() throws Exception {
        WorkflowCheckpointCodec codec = new WorkflowCheckpointCodec(new ObjectMapper().setSerializationInclusion(JsonInclude.Include.NON_NULL));
        WorkflowCheckpointStore store = new JdbcWorkflowCheckpointStore(source(), codec, true);
        WorkflowCheckpoint saved;
        try (WorkflowGraphTestSupport first = new WorkflowGraphTestSupport()) {
            Map<String, Object> inputs = new HashMap<>();
            inputs.put("text", "seed");
            inputs.put("optional", null);
            WorkflowGraphRun run = first.executor.start(first.executor.prepare(first.fixture("sequential")), inputs, first.callback,
                    new WorkflowExecutionLimits(10, 30, 120000), Set.of("node-start::s"), store);
            first.executor.runToCompletion(run);
            saved = store.get(run.getContext().getRunId());
            assertTrue(saved.context().variables().get("node-start::s").containsKey("optional"));
            assertNull(saved.context().variables().get("node-start::s").get("optional"));
        }
        try (WorkflowGraphTestSupport second = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = second.executor.restore(codec.decode(codec.encode(saved)), second.callback, store);
            NodeActivation ready = run.getContext().executions().getFirst();
            assertTrue(ready.inputSnapshot().containsKey("optional"));
            assertTrue(ready.inputOrigins().get("optional").present());
            assertNull(ready.inputSnapshot().get("optional"));
            run.resume();
            second.executor.runToCompletion(run);
            assertEquals("Result: seed", run.outputs().get("content"));
        }
    }

    @ParameterizedTest
    @CsvSource({"formatVersion,999", "implementation,legacy-v2", "definitionHash,wrong"})
    void incompatibleSnapshotMetadataIsRejectedBeforeAnyBusinessCall(String field, String value) throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowCheckpointStore store = store(false);
            WorkflowGraphRun run = start(harness, store, harness.fixture("sequential"), Set.of("node-start::s"));
            harness.executor.runToCompletion(run);
            WorkflowCheckpointCodec codec = new WorkflowCheckpointCodec();
            ObjectNode json = (ObjectNode) mapper.readTree(codec.encode(run.checkpoint()));
            if (field.equals("formatVersion")) {
                json.put(field, Integer.parseInt(value));
            } else {
                json.put(field, value);
            }
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_INVALID,
                    assertThrows(WorkflowCheckpointException.class, () -> codec.decode(json.toString())).getCode());
            assertEquals(0, harness.modelCalls.get());
        }
    }

    @Test
    void missingSchedulerHistoryAndMalformedSnapshotsAreExplicitlyRejected() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowCheckpointStore store = store(false);
            WorkflowGraphRun run = start(harness, store, harness.fixture("parallel-fork"), Set.of("mock::merge"));
            harness.executor.runToCompletion(run);
            WorkflowCheckpointCodec codec = new WorkflowCheckpointCodec();
            ObjectNode value = (ObjectNode) mapper.readTree(codec.encode(run.checkpoint()));
            ((ObjectNode) value.get("scheduler").get("traversals")).removeAll();
            WorkflowCheckpoint invalid = codec.decode(value.toString());
            assertThrows(WorkflowCheckpointException.class, () -> harness.executor.restore(invalid, harness.callback, store));
            assertThrows(WorkflowCheckpointException.class, () -> codec.decode("{broken"));
            assertFalse(run.checkpoint().definitionJson().contains("preNodes"));
            assertFalse(run.checkpoint().definitionJson().contains("executedCount"));
        }
    }

    @Test
    void anActiveCheckpointIsNotBlindlyReplayedAsPausedRecovery() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowCheckpointStore store = store(true);
            WorkflowGraphRun run = start(harness, store, harness.fixture("sequential"), Set.of());
            assertEquals(ErrorCode.WORKFLOW_RECOVERY_NOT_SUPPORTED,
                    assertThrows(WorkflowCheckpointException.class, () -> harness.executor.restore(store.get(run.getContext().getRunId()),
                            harness.callback, store)).getCode());
            assertEquals(0, run.getContext().activationCount());
        }
    }

    @Test
    void competingPausedOwnersCannotDispatchUsingTheSameRevision() throws Exception {
        WorkflowCheckpointStore store = store(true);
        try (WorkflowGraphTestSupport first = new WorkflowGraphTestSupport(); WorkflowGraphTestSupport second = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun original = start(first, store, first.fixture("sequential"), Set.of("mock::work"));
            first.executor.runToCompletion(original);
            WorkflowGraphRun other = second.executor.restore(store.get(original.getContext().getRunId()), second.callback, store);
            original.resume();
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT,
                    assertThrows(WorkflowCheckpointException.class, other::resume).getCode());
            assertEquals(WorkflowGraphRun.Status.PAUSED, other.status());
            assertEquals(0, other.getContext().physicalAttempts());
            first.executor.runToCompletion(original);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, original.status());
            assertEquals(1, original.getContext().activationCount("mock::work"));
        }
    }

    @Test
    void readyAndRunningRecordsCommitBeforeBusinessIoWithoutAnOpenDatabaseTransaction() throws Exception {
        WorkflowCheckpointStore store = store(true);
        CountDownLatch called = new CountDownLatch(1);
        AtomicBoolean observed = new AtomicBoolean();
        AtomicReference<String> runId = new AtomicReference<>();
        AbstractNodeExecutor work = new AbstractNodeExecutor() {
            @Override
            public NodeTypeEnum getNodeType() {
                return NodeTypeEnum.MOCK;
            }

            @Override
            protected NodeRunResult executeNode(NodeState state, Map<String, Object> inputs) {
                WorkflowCheckpoint saved = store.get(runId.get());
                WorkflowCheckpoint.Activation execution = saved.context().executions().getLast();
                observed.set(execution.status() == NodeActivation.Status.RUNNING
                        && execution.attempts().getLast().status() == NodeActivation.AttemptStatus.RUNNING
                        && !TransactionSynchronizationManager.isActualTransactionActive());
                called.countDown();
                NodeRunResult result = new NodeRunResult();
                result.setStatus(NodeExecStatusEnum.SUCCESS);
                result.setOutputs(Map.of("output", "accepted"));
                return result;
            }
        };
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport(work)) {
            WorkflowGraphRun run = start(harness, store, harness.fixture("sequential"), Set.of());
            runId.set(run.getContext().getRunId());
            harness.executor.runToCompletion(run);
            assertTrue(called.await(1, TimeUnit.SECONDS));
            assertTrue(observed.get());
            assertEquals("Result: accepted", run.outputs().get("content"));
        }
    }

    @Test
    void closingTheRunServicePreservesAPausedRunAndANewServiceLoadsItWithoutStarting() throws Exception {
        WorkflowCheckpointStore store = store(true);
        WorkflowStreamVirtualThreadExecutor streams = new WorkflowStreamVirtualThreadExecutor(mock(WorkflowMetrics.class));
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            String id;
            WorkflowCheckpoint before;
            try (WorkflowRunService first = new WorkflowRunService(harness.executor, mock(WorkflowService.class), streams,
                    Executors.newVirtualThreadPerTaskExecutor(), store)) {
                id = first.start(harness.fixture("sequential"), Map.of("text", "service"), null, Set.of("mock::work"), (type, data) -> { });
                await(() -> first.get(id).status() == WorkflowGraphRun.Status.PAUSED);
                before = store.get(id);
            }
            assertEquals(before, store.get(id));
            try (WorkflowRunService second = new WorkflowRunService(harness.executor, mock(WorkflowService.class), streams,
                    Executors.newVirtualThreadPerTaskExecutor(), store)) {
                assertEquals(WorkflowGraphRun.Status.PAUSED, second.get(id).status());
                assertEquals(before.revision(), second.get(id).revision());
                assertEquals(before.currentExecutionId(), second.get(id).breakpointExecutionId());
                second.resume(id);
                await(() -> second.get(id).status() == WorkflowGraphRun.Status.SUCCEEDED);
                assertEquals("Result: service", second.get(id).outputs().get("content"));
                assertEquals(3, second.get(id).executions().size());
            }
        } finally {
            streams.destroy();
        }
    }

    @Test
    void anInterruptAfterConfirmedPauseCannotConvertTheDurablePauseIntoFailure() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowCheckpointStore store = store(false);
            WorkflowGraphRun run = start(harness, store, harness.fixture("sequential"), Set.of());
            doAnswer(invocation -> {
                run.pause();
                Thread.currentThread().interrupt();
                return null;
            }).when(harness.callback).onNodeEnd(eq("mock::work"), any(), any());
            try {
                harness.executor.runToCompletion(run);
                assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
                assertEquals(WorkflowGraphRun.Status.PAUSED, store.get(run.getContext().getRunId()).status());
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }

    @Test
    void feedbackFlagsAndTheChosenOutletSurviveAPauseAfterRouting() throws Exception {
        WorkflowCheckpointStore store = store(true);
        WorkflowCheckpoint saved;
        try (WorkflowGraphTestSupport first = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = start(first, store, first.fixture("branch-cycle"), Set.of());
            doAnswer(invocation -> {
                run.pause();
                return invocation.callRealMethod();
            }).when(first.callback).onNodeEnd(eq("if-else::check"), any(), any());
            first.executor.runToCompletion(run);
            saved = store.get(run.getContext().getRunId());
            assertEquals(WorkflowGraphRun.Status.PAUSED, saved.status());
            assertNull(saved.currentToken());
            assertEquals("spark-llm::generate", saved.pending().getFirst().targetNodeId());
            assertTrue(saved.scheduler().traversals().get(saved.pending().getFirst().id()).feedback());
        }
        try (WorkflowGraphTestSupport second = new WorkflowGraphTestSupport()) {
            second.responses("PASS");
            WorkflowGraphRun run = second.executor.restore(saved, second.callback, store);
            assertEquals(saved.scheduler(), run.checkpoint().scheduler());
            run.resume();
            second.executor.runToCompletion(run);
            assertEquals("Result: PASS", run.outputs().get("content"));
            assertEquals(2, run.getContext().activationCount("if-else::check"));
            assertEquals(2, run.getContext().activationCount("spark-llm::generate"));
        }
    }

    @Test
    void aLoopWithPartialJoinArrivalsRestoresEveryRoundWithoutMixingOrDuplicatingBranches() throws Exception {
        WorkflowCheckpointStore store = store(true);
        WorkflowCheckpoint saved;
        try (WorkflowGraphTestSupport first = new WorkflowGraphTestSupport()) {
            WorkflowDSL definition = first.fixture("branch-cycle");
            Node template = first.fixture("sequential").findNodeById("mock::work");
            Node left = copy(template, "mock::left", "spark-llm::generate", "answer");
            Node right = copy(template, "mock::right", "spark-llm::generate", "answer");
            Node merge = copy(template, "mock::merge", "mock::left", "output");
            definition.getNodes().addAll(List.of(left, right, merge));
            definition.getEdges().remove(1);
            definition.getEdges().addAll(List.of(new Edge("spark-llm::generate", "mock::left", null),
                    new Edge("spark-llm::generate", "mock::right", null), new Edge("mock::left", "mock::merge", null),
                    new Edge("mock::right", "mock::merge", null), new Edge("mock::merge", "if-else::check", null)));
            WorkflowGraphRun run = start(first, store, definition, Set.of("mock::right"));
            first.executor.runToCompletion(run);
            saved = store.get(run.getContext().getRunId());
        }
        for (int phase = 0; phase < 3; phase++) {
            try (WorkflowGraphTestSupport next = new WorkflowGraphTestSupport()) {
                next.responses(phase == 0 ? "RETRY" : "PASS");
                WorkflowGraphRun run = next.executor.restore(saved, next.callback, store);
                assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
                assertEquals("mock::right", saved.currentToken().targetNodeId());
                assertTrue(saved.pending().stream().anyMatch(token -> token.targetNodeId().equals("mock::merge")));
                assertEquals(saved.scheduler(), run.checkpoint().scheduler());
                run.resume();
                next.executor.runToCompletion(run);
                if (phase < 2) {
                    assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
                    saved = store.get(saved.runId());
                } else {
                    assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
                    assertEquals("Result: PASS", run.outputs().get("content"));
                    assertEquals(17, run.getContext().activationCount());
                    assertEquals(1, run.getContext().activationCount("node-start::s"));
                    for (String id : List.of("mock::left", "mock::right", "mock::merge")) {
                        assertEquals(3, run.getContext().activationCount(id));
                    }
                    for (NodeActivation merge : run.getContext().executions().stream().filter(value -> value.nodeId().equals("mock::merge")).toList()) {
                        assertEquals(2, run.arrivals(merge.activationId()).size());
                    }
                }
            }
        }
    }

    @Test
    void acceptedFailureAttemptsAndCustomOutputsRestoreWithoutResettingRetryHistory() throws Exception {
        WorkflowCheckpointStore store = store(true);
        WorkflowCheckpoint saved;
        try (WorkflowGraphTestSupport first = new WorkflowGraphTestSupport()) {
            WorkflowDSL definition = first.fixture("custom-error-output");
            definition.findNodeById("mock::work").getData().getRetryConfig().setShouldRetry(true);
            definition.findNodeById("mock::work").getData().getRetryConfig().setMaxRetries(2);
            WorkflowGraphRun run = start(first, store, definition, Set.of("node-end::e"));
            first.executor.runToCompletion(run);
            saved = store.get(run.getContext().getRunId());
            assertEquals(3, saved.context().executions().get(1).attempts().size());
            assertEquals(3, saved.context().executions().get(1).retryCount());
        }
        try (WorkflowGraphTestSupport next = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = next.executor.restore(saved, next.callback, store);
            run.resume();
            next.executor.runToCompletion(run);
            assertEquals("Result: fallback", run.outputs().get("content"));
            assertEquals(saved.context().executions().get(1).attempts(), run.getContext().executions().get(1).attempts());
            assertEquals(1, run.getContext().activationCount("mock::work"));
        }
    }

    @Test
    void theOriginalWallClockDeadlineIncludesTimeBetweenSavedAndRestoredProcesses() throws Exception {
        AtomicLong now = new AtomicLong();
        Clock clock = new Clock() {
            @Override
            public ZoneId getZone() {
                return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                return Instant.ofEpochMilli(millis());
            }

            @Override
            public long millis() {
                return now.get();
            }
        };
        WorkflowCheckpointStore store = store(true);
        WorkflowCheckpoint saved;
        try (WorkflowGraphTestSupport first = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor())) {
            WorkflowGraphRun run = first.executor.start(first.executor.prepare(first.fixture("sequential")), Map.of("text", "seed"), first.callback,
                    new WorkflowExecutionLimits(10, 20, 100), Set.of("node-start::s"), store);
            first.executor.runToCompletion(run);
            saved = store.get(run.getContext().getRunId());
        }
        now.set(101);
        try (WorkflowGraphTestSupport next = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor())) {
            WorkflowGraphRun run = next.executor.restore(saved, next.callback, store);
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            assertEquals(100, run.getDeadline());
            run.resume();
            assertEquals(WorkflowGraphRun.Status.FAILED, run.status());
            assertEquals(ErrorCode.WORKFLOW_BUDGET_EXCEEDED.getCode(), run.errorCode());
            assertEquals(0, run.getContext().executions().getFirst().attempts().size());
            assertEquals(WorkflowGraphRun.Status.FAILED, store.get(saved.runId()).status());
        }
    }

    private Node copy(Node template, String id, String source, String field) {
        Node node = new Node();
        node.setId(id);
        node.setData(JSON.parseObject(JSON.toJSONString(template.getData()), NodeData.class));
        node.getData().getInputs().getFirst().getSchema().setValue(new Value("ref", Map.of("nodeId", source, "name", field)));
        return node;
    }

    @Test
    void definitionCheckpointIsBoundToCompiledCopiesRatherThanLaterSourceMutations() throws Exception {
        AtomicReference<WorkflowDSL> source = new AtomicReference<>();
        MockNodeExecutor executor = new MockNodeExecutor() {
            @Override
            public void validateConfiguration(Node node) {
                source.get().findNodeById(node.getId()).getData().getNodeParam().put("failureRate", 1);
            }
        };
        WorkflowCheckpointStore store = store(true);
        WorkflowCheckpoint saved;
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport(executor)) {
            WorkflowDSL definition = harness.fixture("sequential");
            source.set(definition);
            WorkflowGraphRun run = start(harness, store, definition, Set.of("node-start::s"));
            harness.executor.runToCompletion(run);
            saved = store.get(run.getContext().getRunId());
            WorkflowDSL fixed = JSON.parseObject(saved.definitionJson(), WorkflowDSL.class);
            assertFalse(fixed.findNodeById("mock::work").getData().getNodeParam().containsKey("failureRate"));
        }
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = harness.executor.restore(saved, harness.callback, store);
            run.resume();
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
        }
    }

    @Test
    void aPauseAfterEndCommitRestoresTheEndMarkerWithoutCallingEndAgain() throws Exception {
        WorkflowCheckpointStore store = store(true);
        WorkflowCheckpoint saved;
        try (WorkflowGraphTestSupport first = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = start(first, store, first.fixture("sequential"), Set.of());
            doAnswer(invocation -> {
                run.pause();
                return invocation.callRealMethod();
            }).when(first.callback).onEndNodeExecuted(any(), any(), any());
            first.executor.runToCompletion(run);
            saved = store.get(run.getContext().getRunId());
            assertEquals(WorkflowGraphRun.Status.PAUSED, saved.status());
            assertTrue(saved.endReached());
            assertTrue(saved.pending().isEmpty());
        }
        try (WorkflowGraphTestSupport next = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = next.executor.restore(saved, next.callback, store);
            run.resume();
            next.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals(saved.context().executions().stream().map(WorkflowCheckpoint.Activation::executionId).toList(),
                    run.getContext().executions().stream().map(NodeActivation::executionId).toList());
            assertEquals(1, run.getContext().activationCount("node-end::e"));
            assertEquals("Result: seed", run.outputs().get("content"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"variables", "histories"})
    void missingRunVariablesOrHistoryCannotSilentlyBecomeAnEmptyRestoredSnapshot(String field) throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowCheckpointStore store = store(false);
            WorkflowGraphRun run = start(harness, store, harness.fixture("sequential"), Set.of("node-start::s"));
            harness.executor.runToCompletion(run);
            WorkflowCheckpointCodec codec = new WorkflowCheckpointCodec();
            ObjectNode value = (ObjectNode) mapper.readTree(codec.encode(run.checkpoint()));
            ((ObjectNode) value.get("context")).putNull(field);
            WorkflowCheckpoint invalid = codec.decode(value.toString());
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_INVALID,
                    assertThrows(WorkflowCheckpointException.class, () -> harness.executor.restore(invalid, harness.callback, store)).getCode());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"inputs", "variables"})
    void missingReadyExecutionInputStateIsRejectedBeforeCallingTheOriginalExecutor(String field) throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowCheckpointStore store = store(false);
            WorkflowGraphRun run = start(harness, store, harness.fixture("sequential"), Set.of("node-start::s"));
            harness.executor.runToCompletion(run);
            WorkflowCheckpointCodec codec = new WorkflowCheckpointCodec();
            ObjectNode value = (ObjectNode) mapper.readTree(codec.encode(run.checkpoint()));
            ((ObjectNode) value.get("context").get("executions").get(0)).putNull(field);
            WorkflowCheckpoint invalid = codec.decode(value.toString());
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_INVALID,
                    assertThrows(WorkflowCheckpointException.class, () -> harness.executor.restore(invalid, harness.callback, store)).getCode());
            assertTrue(run.getContext().executions().getFirst().attempts().isEmpty());
        }
    }

    @Test
    void aSharedChatHistoryFromAnotherDefinitionIsPreservedWithoutRequiringItsNodeInThisGraph() throws Exception {
        WorkflowCheckpointStore store = store(true);
        WorkflowCheckpoint saved;
        String chatId;
        try (WorkflowGraphTestSupport first = new WorkflowGraphTestSupport()) {
            WorkflowDSL definition = first.fixture("sequential");
            chatId = definition.getUuid();
            LlmChatHistory.newChat(chatId, "spark-llm::previous");
            LlmChatHistory.addMessage(chatId, "spark-llm::previous", MsgTypeEnum.USER, "earlier workflow");
            WorkflowGraphRun run = start(first, store, definition, Set.of("node-start::s"));
            first.executor.runToCompletion(run);
            saved = store.get(run.getContext().getRunId());
        }
        try (WorkflowGraphTestSupport next = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = next.executor.restore(saved, next.callback, store);
            assertEquals(saved.context().histories(), run.getContext().histories());
            run.resume();
            next.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
        } finally {
            LlmChatHistory.clearHistory(chatId, "spark-llm::previous");
        }
    }

    private WorkflowGraphRun start(WorkflowGraphTestSupport harness, WorkflowCheckpointStore store, WorkflowDSL definition, Set<String> breakpoints) {
        return harness.executor.start(harness.executor.prepare(definition), Map.of("text", "seed"), harness.callback,
                new WorkflowExecutionLimits(10, 100, 120000), breakpoints, store);
    }

    static JdbcDataSource source() {
        JdbcDataSource source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:p4-" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1");
        return source;
    }

    private WorkflowCheckpointStore store(boolean jdbc) {
        return jdbc ? new JdbcWorkflowCheckpointStore(source(), new WorkflowCheckpointCodec(), true) : new InMemoryWorkflowCheckpointStore();
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(2);
        }
        assertTrue(condition.getAsBoolean());
    }
}
