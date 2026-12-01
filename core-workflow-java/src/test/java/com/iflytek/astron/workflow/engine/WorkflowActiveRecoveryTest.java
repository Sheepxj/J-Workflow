package com.iflytek.astron.workflow.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.alibaba.fastjson2.JSON;
import com.iflytek.astron.workflow.engine.constants.NodeTypeEnum;
import com.iflytek.astron.workflow.engine.context.EngineContextHolder;
import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.NodeState;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.domain.chain.RetryConfig;
import com.iflytek.astron.workflow.engine.execution.InMemoryWorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.JdbcWorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.NodeActivation;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpoint;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointCodec;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointException;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.WorkflowExecutionLimits;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowLease;
import com.iflytek.astron.workflow.engine.execution.WorkflowRecovery;
import com.iflytek.astron.workflow.engine.node.AbstractNodeExecutor;
import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkflowActiveRecoveryTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void leasesFenceExpiredOwnersAndCannotBeBypassedByRevisionOnlyUpdates(boolean jdbc) throws Exception {
        WorkflowCheckpointStore store = store(jdbc);
        MutableClock clock = new MutableClock();
        try (WorkflowGraphTestSupport harness = harness(clock)) {
            WorkflowGraphRun run = start(harness, store, harness.fixture("sequential"), null, Set.of());
            run.pause();
            String id = run.getContext().getRunId();
            WorkflowLease.Owned first = store.acquire(id, "one", clock.millis(), 500);
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT,
                    assertThrows(WorkflowCheckpointException.class, () -> store.acquire(id, "two", clock.millis(), 500)).getCode());
            assertTrue(store.owns(id, first.lease(), clock.millis()));
            clock.advance(501);
            assertEquals(ErrorCode.WORKFLOW_OWNERSHIP_LOST,
                    assertThrows(WorkflowCheckpointException.class, () -> store.renew(id, first.lease(), clock.millis(), 500)).getCode());
            WorkflowLease.Owned second = store.acquire(id, "two", clock.millis(), 500);
            assertEquals(first.lease().epoch() + 1, second.lease().epoch());
            WorkflowCheckpoint next = second.checkpoint().withRevision(second.checkpoint().revision() + 1);
            assertEquals(ErrorCode.WORKFLOW_OWNERSHIP_LOST,
                    assertThrows(WorkflowCheckpointException.class, () -> store.updateOwned(next, next.revision() - 1, first.lease(), clock.millis())).getCode());
            assertThrows(WorkflowCheckpointException.class, () -> store.update(next, next.revision() - 1));
            store.release(id, first.lease());
            assertTrue(store.owns(id, second.lease(), clock.millis()));
            store.updateOwned(next, next.revision() - 1, second.lease(), clock.millis());
            store.release(id, second.lease());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void readyTakeoverDispatchesTheSameActivationAndCommittedWorkIsNeverRepeated(boolean jdbc) throws Exception {
        WorkflowCheckpointStore store = store(jdbc);
        MutableClock clock = new MutableClock();
        try (WorkflowGraphTestSupport first = harness(clock); WorkflowGraphTestSupport second = harness(clock)) {
            WorkflowGraphRun original = start(first, store, first.fixture("sequential"), null, Set.of("mock::work"));
            first.executor.runToCompletion(original);
            NodeActivation ready = original.getContext().executions().getLast();
            original.resume();
            assertFalse(store.recoverableRunIds(clock.millis()).contains(original.getContext().getRunId()));
            clock.advance(15001);
            assertTrue(store.recoverableRunIds(clock.millis()).contains(original.getContext().getRunId()));
            WorkflowGraphRun recovered = second.executor.recover(original.getContext().getRunId(), second.callback, store);
            assertEquals(WorkflowGraphRun.Status.RUNNING, recovered.status());
            assertTrue(recovered.snapshot().recovery().incidents().isEmpty());
            second.executor.runToCompletion(recovered);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, recovered.status());
            assertEquals(ready.executionId(), recovered.getContext().executions().get(1).executionId());
            assertEquals(1, recovered.getContext().activationCount("node-start::s"));
            assertEquals(1, recovered.getContext().execution(ready.executionId()).attempts().size());
            assertFalse(store.recoverableRunIds(clock.millis() + 30000).contains(original.getContext().getRunId()));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void unknownEffectsRequireConfirmationAndCompleteRoutesExactlyOnceWithoutAnotherCall(boolean jdbc) throws Exception {
        WorkflowCheckpointStore store = store(jdbc);
        MutableClock clock = new MutableClock();
        BlockingWork work = new BlockingWork();
        try (var driver = Executors.newVirtualThreadPerTaskExecutor();
             WorkflowGraphTestSupport first = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), work);
             WorkflowGraphTestSupport second = harness(clock)) {
            WorkflowGraphRun original = start(first, store, first.fixture("sequential"), null, Set.of());
            first.executor.tick(original);
            Future<?> old = driver.submit(() -> ignoreFence(() -> first.executor.tick(original)));
            assertTrue(work.entered.await(5, TimeUnit.SECONDS));
            NodeActivation unknown = original.getContext().executions().getLast();
            clock.advance(15001);
            WorkflowGraphRun recovered = second.executor.recover(original.getContext().getRunId(), second.callback, store);
            assertEquals(WorkflowGraphRun.Status.RECOVERY_REQUIRED, recovered.status());
            assertNull(recovered.error());
            assertNull(recovered.getContext().execution(unknown.executionId()).result());
            assertEquals(NodeActivation.AttemptStatus.INTERRUPTED, recovered.getContext().execution(unknown.executionId()).attempts().getFirst().status());
            assertEquals(ErrorCode.WORKFLOW_RECOVERY_REQUIRED.getCode(), assertThrows(NodeCustomException.class, recovered::resume).getCode());
            assertFalse(second.executor.tick(recovered));
            WorkflowRecovery.Incident incident = recovered.snapshot().recovery().incidents().getFirst();
            WorkflowRecovery.Request complete = new WorkflowRecovery.Request(incident.incidentId(), WorkflowRecovery.Action.COMPLETE,
                    Map.of("output", "verified"), "verified", null, 0);
            second.executor.resolve(recovered, unknown.executionId(), complete);
            WorkflowCheckpoint committed = store.get(unknown.runId());
            second.executor.resolve(recovered, unknown.executionId(), complete);
            assertEquals(committed, store.get(unknown.runId()));
            assertEquals(WorkflowGraphRun.Status.PAUSED, recovered.status());
            assertEquals(1, recovered.pending().size());
            assertEquals(unknown.executionId(), recovered.pending().getFirst().sourceExecutionId());
            work.state.get().callback().onNodeStart(0, "mock::work", "late");
            work.state.get().callback().onNodeProcess(0, "mock::work", "work", "owner-late-marker", null);
            work.release.countDown();
            old.get(5, TimeUnit.SECONDS);
            first.callback.finished();
            assertFalse(JSON.toJSONString(first.frames).contains("owner-late-marker"));
            assertEquals(committed, store.get(unknown.runId()));
            recovered.resume();
            second.executor.runToCompletion(recovered);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, recovered.status());
            assertEquals("Result: verified", recovered.outputs().get("content"));
            assertEquals(unknown.executionId(), recovered.getContext().executions().get(1).executionId());
            assertEquals(1, work.calls.get());
            assertEquals(1, recovered.getContext().activationCount("mock::work"));
            assertEquals(complete, recovered.snapshot().recovery().incidents().getFirst().resolution());
            assertThrows(NodeCustomException.class, () -> second.executor.resolve(recovered, unknown.executionId(),
                    new WorkflowRecovery.Request(incident.incidentId(), WorkflowRecovery.Action.COMPLETE, Map.of("output", "different"), null, null, 0)));
        } finally {
            work.release.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void safeRecoveryRetriesWithinTheOriginalAllowanceAndKeepsItsIdempotencyKey(boolean jdbc) throws Exception {
        WorkflowCheckpointStore store = store(jdbc);
        MutableClock clock = new MutableClock();
        BlockingWork work = new BlockingWork();
        BlockingWork replay = new BlockingWork();
        replay.release.countDown();
        try (var driver = Executors.newVirtualThreadPerTaskExecutor();
             WorkflowGraphTestSupport first = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), work);
             WorkflowGraphTestSupport second = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), replay)) {
            WorkflowDSL definition = first.fixture("sequential");
            definition.findNodeById("mock::work").getData().setRetryConfig(retries(1));
            WorkflowGraphRun original = start(first, store, definition, new WorkflowRecovery.Options(Set.of("mock::work")), Set.of());
            first.executor.tick(original);
            Future<?> old = driver.submit(() -> ignoreFence(() -> first.executor.tick(original)));
            assertTrue(work.entered.await(5, TimeUnit.SECONDS));
            NodeActivation interrupted = original.getContext().executions().getLast();
            clock.advance(15001);
            WorkflowGraphRun recovered = second.executor.recover(interrupted.runId(), second.callback, store);
            assertEquals(WorkflowGraphRun.Status.RUNNING, recovered.status());
            assertEquals(NodeActivation.Status.READY, recovered.getContext().execution(interrupted.executionId()).status());
            second.executor.runToCompletion(recovered);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, recovered.status());
            NodeActivation done = recovered.getContext().execution(interrupted.executionId());
            assertEquals(2, done.attempts().size());
            assertEquals(0, done.remainingAttempts());
            assertEquals(1, done.generation());
            assertNotEquals(done.attempts().getFirst().ownerEpoch(), done.attempts().getLast().ownerEpoch());
            assertEquals(work.keys.getFirst(), replay.keys.getFirst());
            assertEquals(interrupted.idempotencyKey(), done.idempotencyKey());
            assertTrue(recovered.snapshot().recovery().incidents().getFirst().automatic());
            work.release.countDown();
            old.get(5, TimeUnit.SECONDS);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, store.get(interrupted.runId()).status());
        } finally {
            work.release.countDown();
        }
    }

    @Test
    void exhaustedRetriesNeedAnExplicitGrantAndDuplicateResolutionCannotGrantTwice() throws Exception {
        WorkflowCheckpointStore store = store(true);
        MutableClock clock = new MutableClock();
        BlockingWork work = new BlockingWork();
        try (var driver = Executors.newVirtualThreadPerTaskExecutor();
             WorkflowGraphTestSupport first = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), work);
             WorkflowGraphTestSupport second = harness(clock)) {
            WorkflowGraphRun original = start(first, store, first.fixture("sequential"), new WorkflowRecovery.Options(Set.of("mock::work")), Set.of());
            first.executor.tick(original);
            Future<?> old = driver.submit(() -> ignoreFence(() -> first.executor.tick(original)));
            assertTrue(work.entered.await(5, TimeUnit.SECONDS));
            NodeActivation unknown = original.getContext().executions().getLast();
            clock.advance(15001);
            WorkflowGraphRun recovered = second.executor.recover(unknown.runId(), second.callback, store);
            assertEquals(WorkflowGraphRun.Status.RECOVERY_REQUIRED, recovered.status());
            String incidentId = recovered.snapshot().recovery().incidents().getFirst().incidentId();
            assertEquals(ErrorCode.WORKFLOW_RETRY_EXHAUSTED.getCode(), assertThrows(NodeCustomException.class,
                    () -> second.executor.resolve(recovered, unknown.executionId(), new WorkflowRecovery.Request(incidentId, WorkflowRecovery.Action.RETRY, null, null, null, 0))).getCode());
            WorkflowRecovery.Request retry = new WorkflowRecovery.Request(incidentId, WorkflowRecovery.Action.RETRY, null, null, null, 1);
            second.executor.resolve(recovered, unknown.executionId(), retry);
            second.executor.resolve(recovered, unknown.executionId(), retry);
            assertEquals(WorkflowGraphRun.Status.PAUSED, recovered.status());
            assertEquals(1, recovered.getContext().execution(unknown.executionId()).remainingAttempts());
            WorkflowGraphRun reloaded = second.executor.restore(store.get(unknown.runId()), second.callback, store);
            reloaded.resume();
            second.executor.runToCompletion(reloaded);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, reloaded.status());
            assertEquals(0, reloaded.getContext().execution(unknown.executionId()).remainingAttempts());
            assertEquals(2, reloaded.getContext().execution(unknown.executionId()).attempts().size());
            assertEquals(1, reloaded.getContext().activationCount("mock::work"));
            work.release.countDown();
            old.get(5, TimeUnit.SECONDS);
        } finally {
            work.release.countDown();
        }
    }

    @Test
    void pausingTakeoverDoesNotDispatchTheSafeRetryUntilExplicitResume() throws Exception {
        WorkflowCheckpointStore store = store(false);
        MutableClock clock = new MutableClock();
        BlockingWork work = new BlockingWork();
        try (var driver = Executors.newVirtualThreadPerTaskExecutor();
             WorkflowGraphTestSupport first = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), work);
             WorkflowGraphTestSupport second = harness(clock)) {
            WorkflowDSL definition = first.fixture("sequential");
            definition.findNodeById("mock::work").getData().setRetryConfig(retries(1));
            WorkflowGraphRun original = start(first, store, definition, new WorkflowRecovery.Options(Set.of("mock::work")), Set.of());
            first.executor.tick(original);
            Future<?> old = driver.submit(() -> ignoreFence(() -> first.executor.tick(original)));
            assertTrue(work.entered.await(5, TimeUnit.SECONDS));
            original.pause();
            assertEquals(WorkflowGraphRun.Status.PAUSING, store.get(original.getContext().getRunId()).status());
            clock.advance(15001);
            WorkflowGraphRun recovered = second.executor.recover(original.getContext().getRunId(), second.callback, store);
            assertEquals(WorkflowGraphRun.Status.PAUSED, recovered.status());
            assertFalse(second.executor.tick(recovered));
            recovered.resume();
            second.executor.runToCompletion(recovered);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, recovered.status());
            work.release.countDown();
            old.get(5, TimeUnit.SECONDS);
        } finally {
            work.release.countDown();
        }
    }

    @Test
    void p4VersionOnePausedCheckpointsHaveAnExplicitMigrationPath() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowCheckpointStore store = store(false);
            WorkflowGraphRun original = start(harness, store, harness.fixture("sequential"), null, Set.of("mock::work"));
            harness.executor.runToCompletion(original);
            WorkflowCheckpointCodec codec = new WorkflowCheckpointCodec();
            ObjectNode json = (ObjectNode) new ObjectMapper().readTree(codec.encode(original.checkpoint()));
            json.put("formatVersion", 1);
            json.remove("recovery");
            json.withObject("/context").withArray("executions").forEach(value -> {
                ((ObjectNode) value).remove(List.of("generation", "additionalAttempts", "idempotencyKey"));
                value.withArray("attempts").forEach(attempt -> ((ObjectNode) attempt).remove(List.of("generation", "ownerEpoch")));
            });
            WorkflowCheckpoint legacy = codec.decode(json.toString());
            assertEquals(1, legacy.formatVersion());
            WorkflowGraphRun restored = harness.executor.restore(legacy, harness.callback, store);
            assertEquals(legacy.runId() + ":" + legacy.currentExecutionId(), restored.getContext().executions().getLast().idempotencyKey());
            restored.resume();
            harness.executor.runToCompletion(restored);
            assertEquals(WorkflowCheckpoint.FORMAT_VERSION, store.get(legacy.runId()).formatVersion());
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, restored.status());
        }
    }

    static WorkflowCheckpointStore store(boolean jdbc) {
        return jdbc ? new JdbcWorkflowCheckpointStore(WorkflowCheckpointRecoveryTest.source(), new WorkflowCheckpointCodec(), true)
                : new InMemoryWorkflowCheckpointStore();
    }

    static WorkflowGraphTestSupport harness(Clock clock) throws Exception {
        return new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor());
    }

    static WorkflowGraphRun start(WorkflowGraphTestSupport harness, WorkflowCheckpointStore store, WorkflowDSL definition,
                                  WorkflowRecovery.Options options, Set<String> breakpoints) {
        return harness.executor.start(harness.executor.prepare(definition), Map.of("text", "seed"), harness.callback,
                new WorkflowExecutionLimits(20, 100, 120000), breakpoints, store, options);
    }

    static RetryConfig retries(int retries) {
        RetryConfig config = new RetryConfig();
        config.setShouldRetry(true);
        config.setMaxRetries(retries);
        config.setRetryInterval(0F);
        config.setErrorStrategy(0);
        return config;
    }

    static void ignoreFence(Runnable action) {
        try {
            action.run();
        } catch (WorkflowCheckpointException fence) {
            assertEquals(ErrorCode.WORKFLOW_OWNERSHIP_LOST, fence.getCode());
        }
    }

    static final class MutableClock extends Clock {
        private final AtomicLong now = new AtomicLong(System.currentTimeMillis());

        void advance(long millis) {
            now.addAndGet(millis);
        }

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
    }

    static final class BlockingWork extends AbstractNodeExecutor {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger calls = new AtomicInteger();
        final AtomicReference<NodeState> state = new AtomicReference<>();
        final List<String> keys = new CopyOnWriteArrayList<>();

        @Override
        public NodeTypeEnum getNodeType() {
            return NodeTypeEnum.MOCK;
        }

        @Override
        protected NodeRunResult executeNode(NodeState nodeState, Map<String, Object> inputs) {
            state.set(nodeState);
            calls.incrementAndGet();
            keys.add(EngineContextHolder.get().getIdempotencyKey());
            entered.countDown();
            boolean waiting = true;
            long stopAt = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (waiting && System.nanoTime() < stopAt) {
                try {
                    waiting = !release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    waiting = release.getCount() != 0;
                }
            }
            NodeRunResult result = new NodeRunResult();
            result.setOutputs(Map.of("output", "completed"));
            return result;
        }
    }
}
