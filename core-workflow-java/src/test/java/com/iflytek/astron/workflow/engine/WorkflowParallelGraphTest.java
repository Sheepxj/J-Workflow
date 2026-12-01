package com.iflytek.astron.workflow.engine;

import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.NodeState;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.domain.chain.Edge;
import com.iflytek.astron.workflow.engine.domain.chain.InputItem;
import com.iflytek.astron.workflow.engine.domain.chain.InputSchema;
import com.iflytek.astron.workflow.engine.domain.chain.Value;
import com.iflytek.astron.workflow.engine.execution.NodeActivation;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.WorkflowExecutionLimits;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowRecovery;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunEvent;
import com.iflytek.astron.workflow.engine.metrics.WorkflowMetrics;
import com.iflytek.astron.workflow.engine.node.impl.mock.MockNodeExecutor;
import com.iflytek.astron.workflow.engine.util.WorkflowStreamVirtualThreadExecutor;
import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class WorkflowParallelGraphTest {
    static final WorkflowExecutionLimits LIMITS = new WorkflowExecutionLimits(20, 100, 180000);
    static final String START = "node-start::s";
    static final String LEFT = "mock::left";
    static final String RIGHT = "mock::right";
    static final String MERGE = "mock::merge";
    static final String END = "node-end::e";
    static final String TAIL = "mock::tail";

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void originalDagEnginesAgreeOnJoinAndSelectedFailureHandler(boolean fail) throws Exception {
        WorkflowDSL reference = dag(fail);
        var streams = new WorkflowStreamVirtualThreadExecutor(mock(WorkflowMetrics.class));
        try (var harness = new WorkflowGraphTestSupport()) {
            var legacy = new ParallelWorkflowEngine(harness.executors, streams);
            var variables = new VariablePool();
            try {
                legacy.execute(reference, variables, Map.of("text", "seed"), (type, data) -> { });
            } finally {
                legacy.destroy();
            }
            WorkflowGraphRun run = start(harness, WorkflowActiveRecoveryTest.store(false), dag(fail), Set.of(), null);
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals("Result: seed", run.outputs().get("content"));
            assertEquals(variables.get(END, "content"), run.outputs().get("content"));
            for (var node : reference.getNodes()) {
                assertEquals(1, run.getContext().activationCount(node.getId()), node.getId());
                assertEquals(node.getExecutedCount().get(), execution(run, node.getId()).attempts().size(), node.getId());
            }
            assertEquals(2, run.arrivals(execution(run, MERGE).activationId()).size());
            if (fail) {
                assertEquals("L", variables.get(TAIL, "output"));
                assertEquals("L", run.getContext().variables().get(TAIL).get("output"));
                assertEquals(NodeActivation.Status.FAILED, execution(run, LEFT).status());
            }
        } finally {
            streams.destroy();
        }
    }

    @Test
    void siblingsOverlapInPhysicalCallsAndPauseDrainsBeforeReloadingPartialJoin() throws Exception {
        WorkflowCheckpointStore store = WorkflowActiveRecoveryTest.store(true);
        CountDownLatch entered = new CountDownLatch(2);
        CountDownLatch left = new CountDownLatch(1);
        CountDownLatch right = new CountDownLatch(1);
        MockNodeExecutor gated = new MockNodeExecutor() {
            @Override
            protected NodeRunResult executeNode(NodeState state, Map<String, Object> inputs) {
                String id = state.node().getId();
                if (Set.of(LEFT, RIGHT).contains(id)) {
                    entered.countDown();
                    awaitLatch(id.equals(LEFT) ? left : right);
                }
                return super.executeNode(state, inputs);
            }
        };
        try (var first = new WorkflowGraphTestSupport(gated); var second = new WorkflowGraphTestSupport();
             var driver = Executors.newVirtualThreadPerTaskExecutor()) {
            WorkflowGraphRun run = start(first, store, withTail(false), Set.of(), null);
            var driving = driver.submit(() -> first.executor.runToCompletion(run));
            try {
                assertTrue(entered.await(8, TimeUnit.SECONDS));
                assertEquals(2, run.snapshot().physicalAttempts());
                run.pause();
                assertEquals(WorkflowGraphRun.Status.PAUSING, run.status());
                left.countDown();
                await(() -> run.snapshot().parallel().batch().branches().getFirst().arrived());
                assertEquals(WorkflowGraphRun.Status.PAUSING, run.status());
                assertFalse(run.getContext().variables().containsKey(LEFT));
                assertEquals("L", run.snapshot().parallel().batch().branches().getFirst().writes().variables().get(LEFT).get("output"));
                assertEquals(0, run.getContext().activationCount(MERGE));
                right.countDown();
                driving.get(8, TimeUnit.SECONDS);
            } finally {
                left.countDown();
                right.countDown();
            }
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            var saved = store.get(run.getContext().getRunId());
            WorkflowGraphRun restored = second.executor.restore(saved, second.callback, store);
            assertEquals(saved.parallel(), restored.snapshot().parallel());
            assertEquals(TAIL, restored.snapshot().parallel().batch().branches().getLast().token().targetNodeId());
            assertEquals(0, restored.getContext().activationCount(MERGE));
            restored.resume();
            second.executor.runToCompletion(restored);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, restored.status());
            assertEquals(execution(run, LEFT).executionId(), execution(restored, LEFT).executionId());
            assertEquals(execution(run, RIGHT).executionId(), execution(restored, TAIL).inputOrigins().get("input").executionId());
            assertEquals("R", restored.getContext().variables().get(TAIL).get("output"));
            assertEquals(2, restored.arrivals(execution(restored, MERGE).activationId()).size());
            assertEquals(1, restored.getContext().activationCount(LEFT));
            assertEquals(1, restored.getContext().activationCount(RIGHT));
        }
    }

    @Test
    void eachLoopCreatesFreshBatchArrivalsAndJoinReadsTheCurrentRound() throws Exception {
        try (var harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = start(harness, WorkflowActiveRecoveryTest.store(true), cycle(), Set.of(MERGE), null);
            List<String> batchIds = new ArrayList<>();
            List<String> leftIds = new ArrayList<>();
            for (int round = 1; round <= 3; round++) {
                harness.executor.runToCompletion(run);
                assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
                var join = run.getContext().executions().getLast();
                assertEquals(round, join.activationNo());
                List<WorkflowGraphRun.Token> arrivals = run.arrivals(join.activationId());
                assertEquals(2, arrivals.size());
                var left = run.getContext().execution(join.inputOrigins().get("input").executionId());
                assertEquals(round, left.activationNo());
                assertTrue(arrivals.stream().anyMatch(token -> token.sourceExecutionId().equals(left.executionId())));
                leftIds.add(left.executionId());
                var batches = run.getContext().events(0, 1000).stream()
                        .filter(event -> event.type() == WorkflowRunEvent.Type.PARALLEL_STARTED).toList();
                assertEquals(round, batches.size());
                batchIds.add((String) batches.getLast().data().get("batchId"));
                if (round == 1) {
                    arrivals.forEach(run::replay);
                }
                run.resume();
            }
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals("Result: PASS", run.outputs().get("content"));
            assertEquals(3, batchIds.stream().distinct().count());
            assertEquals(3, leftIds.stream().distinct().count());
            assertEquals(1, run.getContext().activationCount(START));
        }
    }

    @Test
    void exclusiveMergeDoesNotCreateABatchOrWaitForUnselectedPredecessor() throws Exception {
        try (var harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = start(harness, null, harness.fixture("exclusive-merge"), Set.of(), null);
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertNull(run.snapshot().parallel().batch());
            assertTrue(run.getContext().events(0, 1000).stream().noneMatch(event -> event.type() == WorkflowRunEvent.Type.PARALLEL_STARTED));
            assertTrue(run.getContext().executions().stream().noneMatch(execution -> run.arrivals(execution.activationId()).size() > 1));
        }
    }

    @Test
    void aRoutedFailureUsesOnlyItsSelectedArmAndClearsThePriorRoundOutput() throws Exception {
        var leftCalls = new AtomicInteger();
        var mock = new MockNodeExecutor() {
            @Override
            protected NodeRunResult executeNode(NodeState state, Map<String, Object> inputs) {
                if (state.node().getId().equals(LEFT) && leftCalls.incrementAndGet() > 1) {
                    throw new NodeCustomException(ErrorCode.NODE_RUN_ERROR, "Follow the original failure outlet");
                }
                return super.executeNode(state, inputs);
            }
        };
        try (var harness = new WorkflowGraphTestSupport(mock)) {
            var graph = cycle();
            var retry = WorkflowActiveRecoveryTest.retries(0);
            retry.setErrorStrategy(2);
            graph.findNodeById(LEFT).getData().setRetryConfig(retry);
            var nodes = new ArrayList<>(graph.getNodes());
            nodes.add(withTail(true).findNodeById(TAIL));
            var edges = new ArrayList<>(graph.getEdges());
            edges.add(new Edge(LEFT, TAIL, "intent_chain|fail_one_of"));
            edges.add(new Edge(TAIL, MERGE, null));
            var run = start(harness, WorkflowActiveRecoveryTest.store(true),
                    new WorkflowDSL(graph.getFlowId(), graph.getUuid(), nodes, edges), Set.of(MERGE), null);
            harness.executor.runToCompletion(run);
            assertTrue(run.getContext().executions().getLast().inputOrigins().get("input").present());
            run.resume();
            harness.executor.runToCompletion(run);
            var secondJoin = run.getContext().executions().getLast();
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            assertEquals(2, secondJoin.activationNo());
            assertFalse(secondJoin.inputOrigins().get("input").present());
            assertNull(secondJoin.inputOrigins().get("input").executionId());
            assertFalse(run.getContext().variables().containsKey(LEFT));
            assertEquals(2, run.arrivals(secondJoin.activationId()).size());
            assertEquals(1, run.getContext().activationCount(TAIL));
        }
    }

    @Test
    void unhandledFailureDrainsTheAlreadyDispatchedSiblingAndPreservesItsResult() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var mock = new MockNodeExecutor() {
            @Override
            protected NodeRunResult executeNode(NodeState state, Map<String, Object> inputs) {
                if (state.node().getId().equals(LEFT)) {
                    awaitLatch(entered);
                    throw new NodeCustomException(ErrorCode.NODE_RUN_ERROR, "Unhandled branch failure");
                }
                if (state.node().getId().equals(RIGHT)) {
                    entered.countDown();
                    awaitLatch(release);
                }
                return super.executeNode(state, inputs);
            }
        };
        var store = WorkflowActiveRecoveryTest.store(true);
        try (var harness = new WorkflowGraphTestSupport(mock); var reader = new WorkflowGraphTestSupport();
             var driver = Executors.newVirtualThreadPerTaskExecutor()) {
            var run = start(harness, store, dag(false), Set.of(), null);
            var task = driver.submit(() -> harness.executor.runToCompletion(run));
            try {
                assertTrue(entered.await(8, TimeUnit.SECONDS));
                await(() -> run.snapshot().parallel().batch().branches().getFirst().failure() != null);
                assertEquals(1, run.snapshot().physicalAttempts());
                assertEquals(0, run.getContext().activationCount(MERGE));
                release.countDown();
                task.get(8, TimeUnit.SECONDS);
            } finally {
                release.countDown();
            }
            assertEquals(WorkflowGraphRun.Status.FAILED, run.status());
            var restored = reader.executor.restore(store.get(run.getContext().getRunId()), reader.callback, store);
            assertEquals(NodeActivation.Status.SUCCEEDED, execution(restored, RIGHT).status());
            assertEquals("R", restored.snapshot().parallel().batch().branches().getLast().writes().variables().get(RIGHT).get("output"));
            assertEquals(0, restored.getContext().activationCount(MERGE));
        }
    }

    @Test
    void crossingAndBranchLocalFeedbackAreRejectedBeforeAnyExecutionButSerialStillAcceptsCrossing() throws Exception {
        try (var harness = new WorkflowGraphTestSupport()) {
            WorkflowDSL graph = dag(false);
            var crossing = new ArrayList<>(graph.getEdges());
            crossing.add(new Edge(LEFT, RIGHT, null));
            WorkflowDSL invalid = new WorkflowDSL(graph.getFlowId(), graph.getUuid(), graph.getNodes(), crossing);
            NodeCustomException rejection = assertThrows(NodeCustomException.class, () -> start(harness, null, invalid, Set.of(), null));
            assertEquals(ErrorCode.UNSUPPORTED_WORKFLOW_GRAPH.getCode(), rejection.getCode());
            assertTrue(rejection.getMessage().contains("disjoint fork and join"));
            var serial = harness.executor.start(invalid, Map.of("text", "seed"), harness.callback, LIMITS);
            harness.executor.runToCompletion(serial);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, serial.status());
            var feedback = new ArrayList<>(graph.getEdges());
            feedback.add(new Edge(LEFT, LEFT, "intent_chain|fail_one_of"));
            assertThrows(NodeCustomException.class, () -> start(harness, null,
                    new WorkflowDSL(graph.getFlowId(), graph.getUuid(), graph.getNodes(), feedback), Set.of(), null));
        }
    }

    static WorkflowGraphRun start(WorkflowGraphTestSupport harness, WorkflowCheckpointStore store, WorkflowDSL graph,
                                  Set<String> breakpoints, WorkflowRecovery.Options recovery) {
        return harness.executor.start(harness.executor.prepare(graph), Map.of("text", "seed"), harness.callback,
                LIMITS, breakpoints, store, recovery, true);
    }

    static WorkflowDSL dag(boolean failure) throws Exception {
        if (!failure) {
            return LegacyFixtureSupport.load("parallel-fork");
        }
        WorkflowDSL graph = withTail(true);
        var left = graph.findNodeById(LEFT);
        left.getData().setNodeParam(Map.of("delayMs", 0, "failureRate", 1));
        var retry = WorkflowActiveRecoveryTest.retries(1);
        retry.setErrorStrategy(2);
        left.getData().setRetryConfig(retry);
        return graph;
    }

    static WorkflowDSL withTail(boolean onFailure) throws Exception {
        WorkflowDSL graph = LegacyFixtureSupport.load("parallel-fork");
        var nodes = new ArrayList<>(graph.getNodes());
        var tail = LegacyFixtureSupport.load("sequential").findNodeById("mock::work");
        tail.setId(TAIL);
        tail.getData().setInputs(List.of(onFailure ? literal("L") : reference(RIGHT)));
        nodes.add(tail);
        var edges = new ArrayList<>(graph.getEdges());
        String source = onFailure ? LEFT : RIGHT;
        edges.removeIf(edge -> edge.getSource().equals(source) && edge.getTarget().equals(MERGE));
        edges.add(new Edge(source, TAIL, onFailure ? "intent_chain|fail_one_of" : null));
        edges.add(new Edge(TAIL, MERGE, null));
        return new WorkflowDSL(graph.getFlowId(), graph.getUuid(), nodes, edges);
    }

    private static WorkflowDSL cycle() throws Exception {
        WorkflowDSL loop = LegacyFixtureSupport.load("branch-cycle");
        WorkflowDSL branches = dag(false);
        var nodes = new ArrayList<>(loop.getNodes());
        var fork = LegacyFixtureSupport.load("sequential").findNodeById("mock::work");
        fork.setId("mock::fork");
        nodes.add(fork);
        for (String id : List.of(LEFT, RIGHT, MERGE)) {
            nodes.add(branches.findNodeById(id));
        }
        branches.findNodeById(MERGE).getData().setInputs(List.of(reference(LEFT)));
        var edges = new ArrayList<>(loop.getEdges());
        edges.removeIf(edge -> edge.getTarget().equals("spark-llm::generate"));
        edges.add(new Edge(START, fork.getId(), null));
        edges.add(new Edge("if-else::check", fork.getId(), "branch_one_of::retry"));
        edges.add(new Edge(fork.getId(), LEFT, null));
        edges.add(new Edge(fork.getId(), RIGHT, null));
        edges.add(new Edge(LEFT, MERGE, null));
        edges.add(new Edge(RIGHT, MERGE, null));
        edges.add(new Edge(MERGE, "spark-llm::generate", null));
        return new WorkflowDSL(loop.getFlowId(), loop.getUuid(), nodes, edges);
    }

    static InputItem reference(String nodeId) {
        return input("ref", Map.of("nodeId", nodeId, "name", "output"));
    }

    private static InputItem literal(String value) {
        return input("literal", value);
    }

    private static InputItem input(String type, Object value) {
        return new InputItem("input-input", "input", new InputSchema("string", new Value(type, value)));
    }

    static NodeActivation execution(WorkflowGraphRun run, String nodeId) {
        return run.getContext().executions().stream().filter(item -> item.nodeId().equals(nodeId)).findFirst().orElseThrow();
    }

    static void await(BooleanSupplier test) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        while (!test.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(test.getAsBoolean());
    }

    static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(12, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting for test release");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new NodeCustomException(ErrorCode.INTERRUPTED_ERROR);
        }
    }
}
