package com.iflytek.astron.workflow.engine;

import com.iflytek.astron.workflow.engine.constants.NodeExecStatusEnum;
import com.iflytek.astron.workflow.engine.constants.NodeTypeEnum;
import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.NodeState;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.domain.chain.RetryConfig;
import com.iflytek.astron.workflow.engine.domain.chain.Edge;
import com.iflytek.astron.workflow.engine.domain.chain.Node;
import com.iflytek.astron.workflow.engine.execution.NodeActivation;
import com.iflytek.astron.workflow.engine.execution.WorkflowExecutionLimits;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunEvent;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunSnapshot;
import com.iflytek.astron.workflow.engine.node.AbstractNodeExecutor;
import com.iflytek.astron.workflow.engine.node.NodeExecutor;
import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;

class WorkflowGraphControlTest {
    @ParameterizedTest
    @ValueSource(strings = {"success", "failure", "fallback"})
    void pauseCommitsTheCurrentOutcomeAndResumesEverySelectedSuccessorOnce(String outcome) throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        NodeExecutor work = work((state, inputs) -> {
            if (state.node().getId().equals("mock::work")) {
                entered.countDown();
                awaitIgnoringInterrupt(release);
                if (!outcome.equals("success")) {
                    throw new NodeCustomException(ErrorCode.NODE_RUN_ERROR, "expected");
                }
            }
            return success(Map.of("output", state.node().getId()));
        });
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport(work);
             ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            WorkflowDSL definition = harness.fixture("multiple-outcomes");
            RetryConfig retry = new RetryConfig();
            retry.setShouldRetry(false);
            retry.setErrorStrategy(outcome.equals("failure") ? 2 : 1);
            retry.setCustomOutput(Map.of("output", "fallback"));
            definition.findNodeById("mock::work").getData().setRetryConfig(retry);
            WorkflowGraphRun run = harness.executor.start(definition, Map.of("text", "seed"), harness.callback, null);
            Future<?> driving = callers.submit(() -> harness.executor.runToCompletion(run));
            try {
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                run.pause();
                run.pause();
                assertEquals(WorkflowGraphRun.Status.PAUSING, run.status());
                assertEquals(ErrorCode.WORKFLOW_INVALID_RUN_STATE.getCode(),
                        assertThrows(NodeCustomException.class, run::resume).getCode());
                assertFalse(harness.executor.tick(run));
                assertEquals(2, run.getContext().activationCount());
            } finally {
                release.countDown();
            }
            driving.get(2, TimeUnit.SECONDS);
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            assertEquals(2, run.pending().size());
            assertEquals(0, run.getContext().physicalAttempts());
            NodeActivation completed = run.getContext().executions().getLast();
            assertEquals(1, completed.attempts().size());
            assertEquals(outcome.equals("success") ? NodeExecStatusEnum.SUCCESS
                    : outcome.equals("failure") ? NodeExecStatusEnum.ERR_FAIL_CONDITION : NodeExecStatusEnum.ERR_CODE_MSG,
                    completed.result().getStatus());
            List<WorkflowGraphRun.Token> successors = run.pending();
            run.pause();
            assertEquals(successors, run.pending());
            run.resume();
            run.resume();
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals(1, run.getContext().activationCount("node-start::s"));
            assertEquals(1, run.getContext().activationCount("mock::work"));
            assertEquals(1, run.getContext().activationCount("mock::merge"));
            for (String suffix : List.of("left", "right")) {
                assertEquals(outcome.equals("failure") ? 0 : 1, run.getContext().activationCount("mock::" + suffix));
                assertEquals(outcome.equals("failure") ? 1 : 0, run.getContext().activationCount("mock::fail-" + suffix));
            }
            assertEquals(1, run.getContext().activationCount("node-end::e"));
        }
    }

    @Test
    void eachLoopActivationBreaksOnceAndResumePreservesInputsHistoryAndBudget() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = harness.executor.start(harness.fixture("branch-cycle"), Map.of("text", "seed"),
                    harness.callback, new WorkflowExecutionLimits(3, 8, 10000), Set.of("spark-llm::generate"));
            List<String> executionIds = new ArrayList<>();
            for (int round = 1; round <= 3; round++) {
                harness.executor.runToCompletion(run);
                assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
                NodeActivation ready = run.getContext().executions().getLast();
                executionIds.add(ready.executionId());
                assertEquals(NodeActivation.Status.READY, ready.status());
                assertEquals(round, ready.activationNo());
                assertTrue(ready.attempts().isEmpty());
                assertEquals(Map.of("text", "seed"), ready.inputSnapshot());
                assertEquals(ready.executionId(), run.snapshot().breakpointExecutionId());
                run.pause();
                assertFalse(harness.executor.tick(run));
                assertEquals(round - 1, harness.modelCalls.get());
                run.resume();
                run.resume();
                assertTrue(harness.executor.tick(run));
                assertEquals(ready.executionId(), run.getContext().executions().getLast().executionId());
                assertEquals(1, run.getContext().executions().getLast().attempts().size());
            }
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals(3, new HashSet<>(executionIds).size());
            assertEquals(8, run.getContext().activationCount());
            assertEquals("Result: PASS", run.outputs().get("content"));
            assertEquals(List.of(0, 1, 2), harness.requests.stream().map(request -> request.getHistory().size()).toList());
            assertEquals(3, run.getContext().events(0, 1000).stream()
                    .filter(event -> event.type() == WorkflowRunEvent.Type.BREAKPOINT_REACHED).count());
        }
    }

    @Test
    void aMergedBreakpointKeepsAllArrivalsAndReplayedTokensDoNotRepeatIt() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = harness.executor.start(harness.fixture("parallel-fork"), Map.of("text", "seed"),
                    harness.callback, new WorkflowExecutionLimits(1, 5, 5000), Set.of("mock::merge"));
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            NodeActivation ready = run.getContext().executions().getLast();
            assertEquals(2, run.arrivals(ready.activationId()).size());
            run.arrivals(ready.activationId()).forEach(run::replay);
            run.resume();
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals(5, run.getContext().activationCount());
            assertEquals(1, run.getContext().activationCount("mock::merge"));
            assertEquals(NodeActivation.Status.SUCCEEDED, run.getContext().execution(ready.executionId()).status());
        }
    }

    @Test
    void pausingBeforeStartPreservesTheInitialTokenAndDoesNotAffectAnotherRun() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun first = harness.executor.start(harness.fixture("sequential"), Map.of("text", "first"), harness.callback, null);
            WorkflowGraphRun.Token initial = first.pending().getFirst();
            first.pause();
            first.pause();
            first.replay(initial);
            assertEquals(WorkflowGraphRun.Status.PAUSED, first.status());
            assertFalse(harness.executor.tick(first));
            assertTrue(first.getContext().executions().isEmpty());
            WorkflowGraphRun second = harness.executor.start(harness.fixture("sequential"), Map.of("text", "second"), harness.callback, null);
            harness.executor.runToCompletion(second);
            assertEquals("Result: second", second.outputs().get("content"));
            first.resume();
            first.resume();
            harness.executor.runToCompletion(first);
            assertEquals("Result: first", first.outputs().get("content"));
            assertEquals(1, first.getContext().activationCount("node-start::s"));
            first.pause();
            first.cancel();
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, first.status());
            assertThrows(NodeCustomException.class, first::resume);
        }
    }

    @Test
    void pausingWaitsForTimedOutPhysicalCallsAndKeepsTheAcceptedRetry() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        NodeExecutor work = work((state, inputs) -> {
            if (attempts.incrementAndGet() == 1) {
                awaitIgnoringInterrupt(release);
                return success(Map.of("output", "old"));
            }
            return success(Map.of("output", "accepted"));
        });
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport(work);
             ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            WorkflowDSL definition = harness.fixture("sequential");
            RetryConfig retry = new RetryConfig();
            retry.setShouldRetry(true);
            retry.setMaxRetries(1);
            retry.setTimeout(0.1f);
            retry.setErrorStrategy(0);
            definition.findNodeById("mock::work").getData().setRetryConfig(retry);
            WorkflowGraphRun run = harness.executor.start(definition, Map.of("text", "seed"), harness.callback, null);
            try {
                assertTrue(harness.executor.tick(run));
                assertTrue(harness.executor.tick(run));
                run.pause();
                assertEquals(WorkflowGraphRun.Status.PAUSING, run.status());
                assertEquals(1, run.getContext().physicalAttempts());
                assertFalse(run.getContext().hasPendingExecutions());
                assertEquals(0, run.getContext().activationCount("node-end::e"));
                Future<?> draining = callers.submit(() -> harness.executor.runToCompletion(run));
                assertFalse(draining.isDone());
                release.countDown();
                draining.get(2, TimeUnit.SECONDS);
                assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
                assertEquals("accepted", run.getContext().variables().get("mock::work").get("output"));
                assertEquals(List.of(NodeActivation.AttemptStatus.TIMED_OUT, NodeActivation.AttemptStatus.SUCCEEDED),
                        run.getContext().executions().getLast().attempts().stream().map(NodeActivation.Attempt::status).toList());
                run.resume();
                harness.executor.runToCompletion(run);
                assertEquals("Result: accepted", run.outputs().get("content"));
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void aWorkerQueuedBeforePauseCannotClaimAndResumeUsesTheSameReadyExecution() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        ThreadPoolExecutor workers = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
        workers.submit(() -> awaitIgnoringInterrupt(release));
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport(Clock.systemUTC(), workers);
             ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            WorkflowGraphRun run = harness.executor.start(harness.fixture("sequential"), Map.of("text", "seed"), harness.callback, null);
            Future<Boolean> advancing = callers.submit(() -> harness.executor.tick(run));
            try {
                await(() -> workers.getQueue().size() == 1);
                NodeActivation ready = run.getContext().executions().getFirst();
                run.pause();
                assertFalse(advancing.get(2, TimeUnit.SECONDS));
                assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
                assertTrue(workers.getQueue().isEmpty());
                assertEquals(NodeActivation.Status.READY, run.getContext().execution(ready.executionId()).status());
                assertTrue(run.getContext().execution(ready.executionId()).attempts().isEmpty());
                assertEquals(ready.activationId(), run.snapshot().currentToken().id());
                release.countDown();
                run.resume();
                harness.executor.runToCompletion(run);
                assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
                assertEquals(3, run.getContext().activationCount());
                assertEquals(ready.executionId(), run.getContext().executions().getFirst().executionId());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void cancelInvalidatesANonCooperativeInvocationWithoutWaitingForItsPhysicalExit() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        NodeExecutor work = work((state, inputs) -> {
            entered.countDown();
            awaitIgnoringInterrupt(release);
            state.callback().onNodeProcess(0, state.node().getId(), "work", "late", "");
            return success(Map.of("output", "late"));
        });
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport(work);
             ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            WorkflowGraphRun run = harness.executor.start(harness.fixture("sequential"), Map.of("text", "seed"), harness.callback, null);
            Future<?> driving = callers.submit(() -> harness.executor.runToCompletion(run));
            try {
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                run.cancel();
                run.cancel();
                driving.get(2, TimeUnit.SECONDS);
                assertEquals(WorkflowGraphRun.Status.CANCELLED, run.status());
                assertEquals(1, run.getContext().physicalAttempts());
                long sequence = run.snapshot().lastEventSequence();
                release.countDown();
                await(() -> run.getContext().physicalAttempts() == 0);
                assertTrue(run.getContext().events(sequence, 1000).isEmpty());
                assertFalse(run.getContext().variables().containsKey("mock::work"));
                assertEquals(NodeActivation.Status.CANCELLED, run.getContext().executions().getLast().status());
                assertEquals(0, run.getContext().activationCount("node-end::e"));
                assertFalse(harness.executor.tick(run));
                assertThrows(NodeCustomException.class, run::resume);
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void cancellingABreakpointCancelsItsReadyActivation() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = harness.executor.start(harness.fixture("branch-cycle"), Map.of("text", "seed"),
                    harness.callback, null, Set.of("spark-llm::generate"));
            harness.executor.runToCompletion(run);
            run.cancel();
            assertEquals(WorkflowGraphRun.Status.CANCELLED, run.status());
            assertEquals(NodeActivation.Status.CANCELLED, run.getContext().executions().getLast().status());
            assertNull(run.snapshot().currentToken());
            assertEquals(0, harness.modelCalls.get());
        }
    }

    @Test
    void stateQueriesAndPauseDoNotBlockBehindTheTerminalCallback() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport();
             ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            doAnswer(invocation -> {
                entered.countDown();
                awaitIgnoringInterrupt(release);
                return invocation.callRealMethod();
            }).when(harness.callback).onNodeEnd(eq("mock::work"), any(), any());
            WorkflowGraphRun run = harness.executor.start(harness.fixture("sequential"), Map.of("text", "seed"), harness.callback, null);
            Future<?> driving = callers.submit(() -> harness.executor.runToCompletion(run));
            try {
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                WorkflowRunSnapshot snapshot = callers.submit(() -> {
                    run.pause();
                    return run.snapshot();
                }).get(1, TimeUnit.SECONDS);
                assertEquals(WorkflowGraphRun.Status.PAUSING, snapshot.status());
                assertEquals(NodeActivation.Status.SUCCEEDED, snapshot.executions().getLast().status());
                assertEquals("seed", snapshot.variables().get("mock::work").get("output"));
            } finally {
                release.countDown();
            }
            driving.get(2, TimeUnit.SECONDS);
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            assertEquals(1, run.pending().size());
            run.resume();
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
        }
    }

    @Test
    void pausedWallClockTimeCountsAndExpiredResumeDoesNotDispatch() throws Exception {
        MutableClock clock = new MutableClock();
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor())) {
            WorkflowGraphRun run = harness.executor.start(harness.fixture("sequential"), Map.of("text", "seed"),
                    harness.callback, new WorkflowExecutionLimits(10, 10, 100));
            run.pause();
            long deadline = run.getDeadline();
            clock.millis.set(100);
            run.resume();
            assertEquals(WorkflowGraphRun.Status.FAILED, run.status());
            assertEquals(ErrorCode.WORKFLOW_BUDGET_EXCEEDED.getCode(), run.errorCode());
            assertEquals(deadline, run.getDeadline());
            assertTrue(run.getContext().executions().isEmpty());
        }
    }

    @Test
    void pausingStillHonorsTheDeadlineWhileAnExternalCallIgnoresInterrupts() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        NodeExecutor work = work((state, inputs) -> {
            entered.countDown();
            awaitIgnoringInterrupt(release);
            return success(Map.of("output", "late"));
        });
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport(work);
             ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            WorkflowGraphRun run = harness.executor.start(harness.fixture("sequential"), Map.of("text", "seed"),
                    harness.callback, new WorkflowExecutionLimits(10, 10, 1000));
            Future<?> driving = callers.submit(() -> harness.executor.runToCompletion(run));
            try {
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                run.pause();
                driving.get(3, TimeUnit.SECONDS);
                assertEquals(WorkflowGraphRun.Status.FAILED, run.status());
                assertEquals(ErrorCode.WORKFLOW_BUDGET_EXCEEDED.getCode(), run.errorCode());
                assertEquals(1, run.getContext().physicalAttempts());
                assertFalse(run.getContext().variables().containsKey("mock::work"));
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void eventsHaveStableCursorsAndCorrelateEveryNodeAndAttempt() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = harness.executor.start(harness.fixture("sequential"), Map.of("text", "seed"), harness.callback, null);
            harness.executor.runToCompletion(run);
            List<WorkflowRunEvent> events = run.getContext().events(0, 1000);
            assertEquals(LongStream.rangeClosed(1, events.size()).boxed().toList(), events.stream().map(WorkflowRunEvent::sequence).toList());
            assertEquals(WorkflowRunEvent.Type.RUN_STARTED, events.getFirst().type());
            assertEquals(WorkflowRunEvent.Type.RUN_SUCCEEDED, events.getLast().type());
            assertEquals(events.subList(2, 5), run.getContext().events(2, 3));
            assertTrue(run.getContext().events(events.size(), 10).isEmpty());
            for (WorkflowRunEvent event : events) {
                assertEquals(run.getContext().getRunId(), event.runId());
                if (event.type().name().startsWith("NODE_") || event.type().name().startsWith("ATTEMPT_")) {
                    NodeActivation execution = run.getContext().execution(event.executionId());
                    assertEquals(execution.activationId(), event.activationId());
                    assertEquals(execution.nodeId(), event.nodeId());
                    if (event.type().name().startsWith("ATTEMPT_")) {
                        assertNotNull(event.data().get("attemptId"));
                    }
                }
                assertThrows(UnsupportedOperationException.class, () -> event.data().put("changed", true));
            }
            WorkflowRunSnapshot snapshot = run.snapshot();
            assertEquals(events.size(), snapshot.lastEventSequence());
            assertThrows(UnsupportedOperationException.class, () -> snapshot.variables().get("mock::work").put("output", "changed"));
            assertThrows(NodeCustomException.class, () -> run.getContext().events(-1, 10));
            assertThrows(NodeCustomException.class, () -> run.getContext().events(0, 1001));
        }
    }

    @Test
    void invalidBreakpointIdsAreRejectedBeforeBusinessExecution() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            assertThrows(NodeCustomException.class, () -> harness.executor.start(harness.fixture("sequential"), Map.of(),
                    harness.callback, null, Set.of("missing")));
            Set<String> missing = new HashSet<>();
            missing.add(null);
            assertThrows(NodeCustomException.class, () -> harness.executor.start(harness.fixture("sequential"), Map.of(),
                    harness.callback, null, missing));
            assertTrue(harness.frames.isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"node-start::s", "node-end::e"})
    void startAndEndBreakpointsResumeWithoutRepeatingTheirActivations(String nodeId) throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = harness.executor.start(harness.fixture("sequential"), Map.of("text", "seed"),
                    harness.callback, new WorkflowExecutionLimits(1, 3, 5000), Set.of(nodeId));
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            NodeActivation ready = run.getContext().executions().getLast();
            assertEquals(nodeId, ready.nodeId());
            assertEquals(NodeActivation.Status.READY, ready.status());
            run.resume();
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals("Result: seed", run.outputs().get("content"));
            assertEquals(3, run.getContext().activationCount());
            assertEquals(NodeActivation.Status.SUCCEEDED, run.getContext().execution(ready.executionId()).status());
        }
    }

    @Test
    void pausingAfterEndCommitResumesToSuccessWithoutRepeatingEnd() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = harness.executor.start(harness.fixture("sequential"), Map.of("text", "seed"), harness.callback, null);
            doAnswer(invocation -> {
                run.pause();
                return invocation.callRealMethod();
            }).when(harness.callback).onEndNodeExecuted(any(), any(), any());
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            assertEquals("Result: seed", run.outputs().get("content"));
            assertTrue(run.pending().isEmpty());
            run.resume();
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals(3, run.getContext().activationCount());
            assertEquals(1, run.getContext().activationCount("node-end::e"));
        }
    }

    @Test
    void pausingAnInvocationPreservesItsOriginalRetryAllowanceAndBackoff() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        NodeExecutor work = work((state, inputs) -> {
            if (attempts.incrementAndGet() == 1) {
                entered.countDown();
                awaitIgnoringInterrupt(release);
                throw new NodeCustomException(ErrorCode.NODE_RUN_ERROR, "retry this invocation");
            }
            return success(Map.of("output", "accepted"));
        });
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport(work);
             ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            WorkflowDSL definition = harness.fixture("sequential");
            RetryConfig retry = new RetryConfig();
            retry.setShouldRetry(true);
            retry.setMaxRetries(1);
            retry.setRetryInterval(0.02f);
            retry.setErrorStrategy(0);
            definition.findNodeById("mock::work").getData().setRetryConfig(retry);
            WorkflowGraphRun run = harness.executor.start(definition, Map.of("text", "seed"), harness.callback, null);
            Future<?> driving = callers.submit(() -> harness.executor.runToCompletion(run));
            try {
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                run.pause();
                release.countDown();
                driving.get(2, TimeUnit.SECONDS);
                assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
                assertEquals(2, attempts.get());
                assertEquals(1, run.getContext().activationCount("mock::work"));
                assertEquals(2, run.getContext().executions().getLast().attempts().size());
                run.resume();
                harness.executor.runToCompletion(run);
                assertEquals("Result: accepted", run.outputs().get("content"));
                assertEquals(2, attempts.get());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void pausingAfterIfElseCommitKeepsAllTargetsOfTheChosenCase() throws Exception {
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            harness.responses("PASS");
            WorkflowDSL definition = harness.fixture("branch-cycle");
            Node extra = harness.fixture("sequential").findNodeById("mock::work");
            definition.getNodes().add(extra);
            definition.getEdges().add(new Edge("if-else::check", "mock::work", "branch_one_of::pass"));
            definition.getEdges().add(new Edge("mock::work", "node-end::e", null));
            WorkflowGraphRun run = harness.executor.start(definition, Map.of("text", "seed"), harness.callback, null);
            doAnswer(invocation -> {
                run.pause();
                return invocation.callRealMethod();
            }).when(harness.callback).onNodeEnd(eq("if-else::check"), any(), any());
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.PAUSED, run.status());
            assertEquals(Set.of("mock::work", "node-end::e"), new HashSet<>(run.pending().stream()
                    .map(WorkflowGraphRun.Token::targetNodeId).toList()));
            assertEquals("branch_one_of::pass", run.getContext().executions().getLast().result().getSelectedHandle());
            run.resume();
            harness.executor.runToCompletion(run);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertEquals(1, run.getContext().activationCount("if-else::check"));
            assertEquals(1, run.getContext().activationCount("mock::work"));
            assertEquals(1, run.getContext().activationCount("node-end::e"));
            assertEquals(1, harness.modelCalls.get());
        }
    }

    private static NodeExecutor work(Work work) {
        return new AbstractNodeExecutor() {
            @Override
            public NodeTypeEnum getNodeType() {
                return NodeTypeEnum.MOCK;
            }

            @Override
            protected NodeRunResult executeNode(NodeState state, Map<String, Object> inputs) {
                return work.execute(state, inputs);
            }
        };
    }

    private static NodeRunResult success(Map<String, Object> outputs) {
        NodeRunResult result = new NodeRunResult();
        result.setOutputs(outputs);
        result.setStatus(NodeExecStatusEnum.SUCCESS);
        return result;
    }

    private static void awaitIgnoringInterrupt(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException ignored) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(2);
        }
        assertTrue(condition.getAsBoolean());
    }

    private interface Work {
        NodeRunResult execute(NodeState state, Map<String, Object> inputs);
    }

    private static final class MutableClock extends Clock {
        private final AtomicLong millis = new AtomicLong();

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
            return millis.get();
        }
    }
}
