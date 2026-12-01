package com.iflytek.astron.workflow.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.NodeState;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.domain.chain.Edge;
import com.iflytek.astron.workflow.engine.execution.NodeActivation;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointCodec;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointException;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowRecovery;
import com.iflytek.astron.workflow.engine.node.impl.mock.MockNodeExecutor;
import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.LEFT;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.MERGE;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.RIGHT;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.START;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.TAIL;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.await;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.awaitLatch;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.execution;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.start;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkflowParallelRecoveryTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void partialJoinSurvivesTakeoverAndMultipleUnknownSiblingsResolveIndependently(boolean autoRetry) throws Exception {
        var store = WorkflowActiveRecoveryTest.store(true);
        var clock = new WorkflowActiveRecoveryTest.MutableClock();
        var entered = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        MockNodeExecutor blocked = new MockNodeExecutor() {
            @Override
            protected NodeRunResult executeNode(NodeState state, Map<String, Object> inputs) {
                if (Set.of(RIGHT, TAIL).contains(state.node().getId())) {
                    entered.countDown();
                    awaitLatch(release);
                }
                return super.executeNode(state, inputs);
            }
        };
        try (var first = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), blocked);
             var second = WorkflowActiveRecoveryTest.harness(clock);
             var driver = Executors.newVirtualThreadPerTaskExecutor()) {
            var definition = threeBranches();
            var run = start(first, store, definition, Set.of(), new WorkflowRecovery.Options(autoRetry ? Set.of(TAIL) : Set.of()));
            String id = run.getContext().getRunId();
            first.executor.tick(run);
            var future = driver.submit(() -> WorkflowActiveRecoveryTest.ignoreFence(() -> first.executor.tick(run)));
            try {
                assertTrue(entered.await(8, TimeUnit.SECONDS));
                await(() -> store.get(id).parallel().batch().branches().getFirst().arrived());
                var left = execution(run, LEFT);
                clock.advance(15001);
                var recovered = second.executor.recover(id, second.callback, store);
                assertEquals(WorkflowGraphRun.Status.RECOVERY_REQUIRED, recovered.status());
                assertEquals(0, recovered.getContext().activationCount(MERGE));
                assertEquals(left.executionId(), execution(recovered, LEFT).executionId());
                var right = execution(recovered, RIGHT);
                var tail = execution(recovered, TAIL);
                var incidents = recovered.snapshot().recovery().incidents().stream()
                        .collect(Collectors.toMap(WorkflowRecovery.Incident::executionId, Function.identity()));
                assertEquals(2, incidents.size());
                assertEquals(autoRetry, incidents.get(tail.executionId()).automatic());
                assertEquals(NodeActivation.AttemptStatus.INTERRUPTED, right.attempts().getFirst().status());
                var rightIncident = incidents.get(right.executionId());
                second.executor.resolve(recovered, right.executionId(), new WorkflowRecovery.Request(rightIncident.incidentId(),
                        WorkflowRecovery.Action.COMPLETE, Map.of("output", "confirmed-R"), null, null, 0));
                if (!autoRetry) {
                    assertEquals(WorkflowGraphRun.Status.RECOVERY_REQUIRED, recovered.status());
                    assertEquals(ErrorCode.WORKFLOW_RECOVERY_REQUIRED.getCode(), assertThrows(NodeCustomException.class, recovered::resume).getCode());
                    var tailIncident = incidents.get(tail.executionId());
                    second.executor.resolve(recovered, tail.executionId(), new WorkflowRecovery.Request(tailIncident.incidentId(),
                            WorkflowRecovery.Action.RETRY, null, null, null, 0));
                }
                assertEquals(WorkflowGraphRun.Status.PAUSED, recovered.status());
                var paused = store.get(id);
                assertEquals(2, paused.parallel().batch().branches().stream().filter(branch -> branch.arrived()).count());
                release.countDown();
                future.get(8, TimeUnit.SECONDS);
                assertEquals(paused, store.get(id));
                var restored = second.executor.restore(paused, second.callback, store);
                restored.resume();
                second.executor.runToCompletion(restored);
                assertEquals(WorkflowGraphRun.Status.SUCCEEDED, restored.status());
                assertEquals("confirmed-R", restored.getContext().variables().get(RIGHT).get("output"));
                assertEquals(left.executionId(), execution(restored, LEFT).executionId());
                var retried = execution(restored, TAIL);
                assertEquals(tail.executionId(), retried.executionId());
                assertEquals(tail.idempotencyKey(), retried.idempotencyKey());
                assertEquals(2, retried.attempts().size());
                assertEquals(3, restored.arrivals(execution(restored, MERGE).activationId()).size());
                assertEquals(1, restored.getContext().activationCount(MERGE));
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void checkpointRejectsAParallelArrivalThatDoesNotBelongToItsBranch() throws Exception {
        var store = WorkflowActiveRecoveryTest.store(true);
        try (var harness = new WorkflowGraphTestSupport()) {
            var run = start(harness, store, WorkflowParallelGraphTest.withTail(false), Set.of(TAIL), null);
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            var codec = new WorkflowCheckpointCodec();
            var snapshot = (ObjectNode) new ObjectMapper().readTree(codec.encode(store.get(run.getContext().getRunId())));
            var branches = snapshot.at("/parallel/batch/branches");
            ((ObjectNode) branches.get(0)).set("token", branches.get(1).get("token"));
            var malformed = codec.decode(snapshot.toString());
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_INVALID,
                    assertThrows(WorkflowCheckpointException.class,
                            () -> harness.executor.restore(malformed, harness.callback, store)).getCode());
        }
    }

    @Test
    void versionTwoCheckpointContinuesUsingItsSerialMode() throws Exception {
        var store = WorkflowActiveRecoveryTest.store(false);
        try (var first = new WorkflowGraphTestSupport(); var second = new WorkflowGraphTestSupport()) {
            var initial = first.executor.start(first.executor.prepare(WorkflowParallelGraphTest.dag(false)),
                    Map.of("text", "seed"), first.callback, WorkflowParallelGraphTest.LIMITS, Set.of(LEFT));
            first.executor.runToCompletion(initial);
            var codec = new WorkflowCheckpointCodec();
            var json = (ObjectNode) new ObjectMapper().readTree(codec.encode(initial.checkpoint()));
            json.put("formatVersion", 2);
            json.remove("parallel");
            var saved = codec.decode(json.toString());
            store.create(saved);
            var restored = second.executor.restore(store.get(saved.runId()), second.callback, store);
            assertFalse(restored.snapshot().parallel().enabled());
            restored.resume();
            second.executor.runToCompletion(restored);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, restored.status());
            assertEquals(saved.currentExecutionId(), execution(restored, LEFT).executionId());
        }
    }

    private static WorkflowDSL threeBranches() throws Exception {
        var dag = WorkflowParallelGraphTest.dag(false);
        var nodes = new ArrayList<>(dag.getNodes());
        var third = LegacyFixtureSupport.load("sequential").findNodeById("mock::work");
        third.setId(TAIL);
        third.getData().setRetryConfig(WorkflowActiveRecoveryTest.retries(1));
        nodes.add(third);
        var edges = new ArrayList<>(dag.getEdges());
        edges.add(new Edge(START, TAIL, null));
        edges.add(new Edge(TAIL, MERGE, null));
        return new WorkflowDSL(dag.getFlowId(), dag.getUuid(), nodes, edges);
    }
}
