package com.iflytek.astron.workflow.engine;

import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.NodeState;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.domain.chain.Edge;
import com.iflytek.astron.workflow.engine.execution.JdbcWorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.NodeActivation;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpoint;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointCodec;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointException;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowRecovery;
import com.iflytek.astron.workflow.engine.node.impl.condition.IfElseNodeExecutor;
import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryTest.harness;
import static com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryTest.ignoreFence;
import static com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryTest.start;
import static com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryTest.store;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkflowRecoveryTransactionTest {
    @Test
    void manualCompletionAndSuccessorsRollBackTogetherWhenTheDatabaseRejectsTheCommit() throws Exception {
        var source = WorkflowCheckpointRecoveryTest.source();
        var jdbc = new JdbcTemplate(source);
        WorkflowCheckpointStore store = new JdbcWorkflowCheckpointStore(source, new WorkflowCheckpointCodec(), true);
        var clock = new WorkflowActiveRecoveryTest.MutableClock();
        var work = new WorkflowActiveRecoveryTest.BlockingWork();
        try (var driver = Executors.newVirtualThreadPerTaskExecutor();
             WorkflowGraphTestSupport first = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), work);
             WorkflowGraphTestSupport second = harness(clock);
             WorkflowGraphTestSupport third = harness(clock)) {
            WorkflowGraphRun original = start(first, store, first.fixture("sequential"), null, Set.of());
            first.executor.tick(original);
            var old = driver.submit(() -> ignoreFence(() -> first.executor.tick(original)));
            assertTrue(work.entered.await(5, TimeUnit.SECONDS));
            clock.advance(15001);
            WorkflowGraphRun recovered = second.executor.recover(original.getContext().getRunId(), second.callback, store);
            WorkflowCheckpoint unknown = store.get(original.getContext().getRunId());
            var incident = recovered.snapshot().recovery().incidents().getFirst();
            var complete = new WorkflowRecovery.Request(incident.incidentId(), WorkflowRecovery.Action.COMPLETE,
                    Map.of("output", "confirmed"), null, null, 0);
            jdbc.execute("ALTER TABLE workflow_graph_run ADD CONSTRAINT reject_confirm CHECK (status <> 'PAUSED')");
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_STORAGE_ERROR,
                    assertThrows(WorkflowCheckpointException.class, () -> second.executor.resolve(recovered, incident.executionId(), complete)).getCode());
            assertEquals(unknown, store.get(unknown.runId()));
            assertNull(recovered.getContext().execution(incident.executionId()).result());
            assertEquals(unknown.pending(), recovered.pending());
            jdbc.execute("ALTER TABLE workflow_graph_run DROP CONSTRAINT reject_confirm");
            WorkflowGraphRun retry = third.executor.restore(store.get(unknown.runId()), third.callback, store);
            third.executor.resolve(retry, incident.executionId(), complete);
            assertEquals(1, retry.pending().size());
            retry.resume();
            third.executor.runToCompletion(retry);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, retry.status());
            assertEquals("Result: confirmed", retry.outputs().get("content"));
            assertEquals(1, work.calls.get());
            work.release.countDown();
            old.get(5, TimeUnit.SECONDS);
        } finally {
            work.release.countDown();
        }
    }

    @Test
    void confirmingAnOriginalConditionalOutletRetainsEverySelectedTargetAndActualArrivalMerge() throws Exception {
        WorkflowCheckpointStore store = store(true);
        var clock = new WorkflowActiveRecoveryTest.MutableClock();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        IfElseNodeExecutor condition = new IfElseNodeExecutor() {
            @Override
            protected NodeRunResult executeNode(NodeState state, Map<String, Object> inputs) {
                entered.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                return super.executeNode(state, inputs);
            }
        };
        try (var driver = Executors.newVirtualThreadPerTaskExecutor();
             WorkflowGraphTestSupport first = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), condition);
             WorkflowGraphTestSupport second = harness(clock)) {
            WorkflowDSL base = first.fixture("branch-cycle");
            var nodes = new ArrayList<>(base.getNodes());
            var additional = LegacyFixtureSupport.load("sequential").findNodeById("mock::work");
            nodes.add(additional);
            var edges = new ArrayList<>(base.getEdges());
            Edge branch = new Edge();
            branch.setSourceNodeId("if-else::check");
            branch.setTargetNodeId("mock::work");
            branch.setSourceHandle("branch_one_of::pass");
            edges.add(branch);
            Edge merge = new Edge();
            merge.setSourceNodeId("mock::work");
            merge.setTargetNodeId("node-end::e");
            edges.add(merge);
            WorkflowGraphRun original = start(first, store, new WorkflowDSL(base.getFlowId(), base.getUuid(), nodes, edges), null, Set.of());
            first.executor.tick(original);
            first.executor.tick(original);
            var old = driver.submit(() -> ignoreFence(() -> first.executor.tick(original)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            clock.advance(15001);
            WorkflowGraphRun recovered = second.executor.recover(original.getContext().getRunId(), second.callback, store);
            var incident = recovered.snapshot().recovery().incidents().getFirst();
            WorkflowCheckpoint before = store.get(original.getContext().getRunId());
            assertEquals(ErrorCode.WORKFLOW_ROUTING_ERROR.getCode(), assertThrows(NodeCustomException.class,
                    () -> second.executor.resolve(recovered, incident.executionId(), new WorkflowRecovery.Request(incident.incidentId(),
                            WorkflowRecovery.Action.COMPLETE, Map.of(), null, "undeclared", 0))).getCode());
            assertEquals(before, store.get(before.runId()));
            second.executor.resolve(recovered, incident.executionId(), new WorkflowRecovery.Request(incident.incidentId(),
                    WorkflowRecovery.Action.COMPLETE, Map.of(), null, "branch_one_of::pass", 0));
            assertEquals(2, recovered.pending().size());
            recovered.resume();
            second.executor.runToCompletion(recovered);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, recovered.status());
            assertEquals(1, recovered.getContext().activationCount("mock::work"));
            assertEquals(1, recovered.getContext().activationCount("if-else::check"));
            assertEquals(1, recovered.getContext().activationCount("node-end::e"));
            NodeActivation end = recovered.getContext().executions().getLast();
            assertEquals(2, recovered.arrivals(end.activationId()).size());
            release.countDown();
            old.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
        }
    }

    @Test
    void anotherCrashInTheSameActivationCannotResetItsOriginalRetryAllowance() throws Exception {
        WorkflowCheckpointStore store = store(true);
        var clock = new WorkflowActiveRecoveryTest.MutableClock();
        var firstCall = new WorkflowActiveRecoveryTest.BlockingWork();
        var secondCall = new WorkflowActiveRecoveryTest.BlockingWork();
        try (var driver = Executors.newVirtualThreadPerTaskExecutor();
             WorkflowGraphTestSupport first = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), firstCall);
             WorkflowGraphTestSupport second = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), secondCall);
             WorkflowGraphTestSupport third = harness(clock)) {
            WorkflowDSL definition = first.fixture("sequential");
            definition.findNodeById("mock::work").getData().setRetryConfig(WorkflowActiveRecoveryTest.retries(1));
            WorkflowGraphRun original = start(first, store, definition, new WorkflowRecovery.Options(Set.of("mock::work")), Set.of());
            first.executor.tick(original);
            var oldFirst = driver.submit(() -> ignoreFence(() -> first.executor.tick(original)));
            assertTrue(firstCall.entered.await(5, TimeUnit.SECONDS));
            clock.advance(15001);
            WorkflowGraphRun retry = second.executor.recover(original.getContext().getRunId(), second.callback, store);
            var oldSecond = driver.submit(() -> ignoreFence(() -> second.executor.tick(retry)));
            assertTrue(secondCall.entered.await(5, TimeUnit.SECONDS));
            clock.advance(15001);
            WorkflowGraphRun exhausted = third.executor.recover(original.getContext().getRunId(), third.callback, store);
            assertEquals(WorkflowGraphRun.Status.RECOVERY_REQUIRED, exhausted.status());
            NodeActivation unknown = exhausted.getContext().executions().getLast();
            assertEquals(0, unknown.remainingAttempts());
            assertEquals(2, unknown.attempts().size());
            assertEquals(1, unknown.generation());
            assertTrue(unknown.attempts().stream().allMatch(attempt -> attempt.status() == NodeActivation.AttemptStatus.INTERRUPTED));
            assertEquals(firstCall.keys.getFirst(), secondCall.keys.getFirst());
            assertEquals(2, exhausted.snapshot().recovery().incidents().size());
            var incident = exhausted.snapshot().recovery().incidents().getLast();
            assertEquals(ErrorCode.WORKFLOW_RETRY_EXHAUSTED.getCode(), assertThrows(NodeCustomException.class,
                    () -> third.executor.resolve(exhausted, unknown.executionId(), new WorkflowRecovery.Request(incident.incidentId(),
                            WorkflowRecovery.Action.RETRY, null, null, null, 0))).getCode());
            third.executor.resolve(exhausted, unknown.executionId(), new WorkflowRecovery.Request(incident.incidentId(),
                    WorkflowRecovery.Action.COMPLETE, Map.of("output", "verified"), null, null, 0));
            exhausted.resume();
            third.executor.runToCompletion(exhausted);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, exhausted.status());
            assertEquals(unknown.executionId(), exhausted.getContext().executions().get(1).executionId());
            firstCall.release.countDown();
            secondCall.release.countDown();
            oldFirst.get(5, TimeUnit.SECONDS);
            oldSecond.get(5, TimeUnit.SECONDS);
        } finally {
            firstCall.release.countDown();
            secondCall.release.countDown();
        }
    }
}
