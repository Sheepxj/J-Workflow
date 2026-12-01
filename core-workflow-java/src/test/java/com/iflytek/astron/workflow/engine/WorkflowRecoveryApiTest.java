package com.iflytek.astron.workflow.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.iflytek.astron.workflow.controller.WorkflowRunController;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.execution.NodeActivation;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpoint;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowRecovery;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunService;
import com.iflytek.astron.workflow.engine.metrics.WorkflowMetrics;
import com.iflytek.astron.workflow.engine.util.WorkflowStreamVirtualThreadExecutor;
import com.iflytek.astron.workflow.flow.service.WorkflowService;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryTest.harness;
import static com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryTest.ignoreFence;
import static com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryTest.start;
import static com.iflytek.astron.workflow.engine.WorkflowActiveRecoveryTest.store;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class WorkflowRecoveryApiTest {
    @Test
    void aNewServiceCanQueryForeignActiveRunsAndItsScannerRecoversOnlyAfterExpiry() throws Exception {
        WorkflowCheckpointStore store = store(true);
        var clock = new WorkflowActiveRecoveryTest.MutableClock();
        var work = new WorkflowActiveRecoveryTest.BlockingWork();
        var streams = new WorkflowStreamVirtualThreadExecutor(mock(WorkflowMetrics.class));
        try (var driver = Executors.newVirtualThreadPerTaskExecutor();
             WorkflowGraphTestSupport first = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), work);
             WorkflowGraphTestSupport second = harness(clock);
             WorkflowRunService runs = new WorkflowRunService(second.executor, mock(WorkflowService.class), streams, Executors.newVirtualThreadPerTaskExecutor(), store)) {
            MockMvc mvc = MockMvcBuilders.standaloneSetup(new WorkflowRunController(runs)).build();
            WorkflowGraphRun original = start(first, store, first.fixture("sequential"), null, Set.of());
            first.executor.tick(original);
            var old = driver.submit(() -> ignoreFence(() -> first.executor.tick(original)));
            assertTrue(work.entered.await(5, TimeUnit.SECONDS));
            String id = original.getContext().getRunId();
            mvc.perform(get("/api/workflow/runs/{id}", id)).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("RUNNING"));
            mvc.perform(post("/api/workflow/runs/{id}/recover", id)).andExpect(status().isConflict());
            clock.advance(15001);
            runs.scanRecoverable();
            var unknown = runs.get(id);
            assertEquals(WorkflowGraphRun.Status.RECOVERY_REQUIRED, unknown.status());
            String executionId = unknown.executions().getLast().executionId();
            String incidentId = unknown.recovery().incidents().getFirst().incidentId();
            mvc.perform(get("/api/workflow/runs/{id}", id)).andExpect(status().isOk())
                    .andExpect(jsonPath("$.executions[1].status").value("INTERRUPTED"))
                    .andExpect(jsonPath("$.executions[1].remainingAttempts").value(0))
                    .andExpect(jsonPath("$.recovery.incidents[0].incidentId").value(incidentId));
            mvc.perform(post("/api/workflow/runs/{id}/resume", id)).andExpect(status().isConflict()).andExpect(jsonPath("$.code").value(1115));
            mvc.perform(post("/api/workflow/runs/{id}/executions/{execution}/resolve", id, executionId)
                    .contentType(MediaType.APPLICATION_JSON).content("{\"incidentId\":\"" + incidentId + "\",\"action\":\"RETRY\"}"))
                    .andExpect(status().isConflict()).andExpect(jsonPath("$.code").value(1116));
            String complete = new ObjectMapper().writeValueAsString(new WorkflowRecovery.Request(incidentId, WorkflowRecovery.Action.COMPLETE,
                    Map.of("output", "verified"), null, null, 0));
            mvc.perform(post("/api/workflow/runs/{id}/executions/{execution}/resolve", id, executionId)
                    .contentType(MediaType.APPLICATION_JSON).content(complete)).andExpect(status().isOk())
                    .andExpect(jsonPath("$.status").value("PAUSED")).andExpect(jsonPath("$.pending.length()").value(1));
            long revision = runs.get(id).revision();
            mvc.perform(post("/api/workflow/runs/{id}/executions/{execution}/resolve", id, executionId)
                    .contentType(MediaType.APPLICATION_JSON).content(complete)).andExpect(status().isOk())
                    .andExpect(jsonPath("$.revision").value(revision));
            mvc.perform(post("/api/workflow/runs/{id}/resume", id)).andExpect(status().isAccepted());
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (runs.get(id).status() != WorkflowGraphRun.Status.SUCCEEDED && System.nanoTime() < until) {
                TimeUnit.MILLISECONDS.sleep(10);
            }
            assertEquals("Result: verified", runs.get(id).outputs().get("content"));
            work.release.countDown();
            old.get(5, TimeUnit.SECONDS);
        } finally {
            work.release.countDown();
            streams.destroy();
        }
    }

    @Test
    void safeRetryPolicyIsValidatedAndSavedOutsideTheOriginalDsl() throws Exception {
        var streams = new WorkflowStreamVirtualThreadExecutor(mock(WorkflowMetrics.class));
        WorkflowCheckpointStore store = store(false);
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport();
             WorkflowRunService runs = new WorkflowRunService(harness.executor, mock(WorkflowService.class), streams,
                     Executors.newVirtualThreadPerTaskExecutor(), store)) {
            MockMvc mvc = MockMvcBuilders.standaloneSetup(new WorkflowRunController(runs)).build();
            WorkflowDSL definition = harness.fixture("sequential");
            var request = new ObjectMapper().valueToTree(Map.of("definition", definition, "breakpoints", Set.of("node-start::s"),
                    "recovery", Map.of("safeRetryNodes", Set.of("missing"))));
            mvc.perform(post("/api/workflow/runs").contentType(MediaType.APPLICATION_JSON).content(request.toString())).andExpect(status().isBadRequest());
            String id = runs.start(definition, Map.of(), null, Set.of("node-start::s"), (type, data) -> { }, new WorkflowRecovery.Options(Set.of("mock::work")));
            WorkflowCheckpoint saved = store.get(id);
            assertEquals(Set.of("mock::work"), saved.recovery().options().safeRetryNodes());
            assertTrue(!saved.definitionJson().contains("safeRetryNodes"));
            runs.cancel(id);
        } finally {
            streams.destroy();
        }
    }

    @Test
    void cancellingAnUnknownRunPreservesItsUnknownHistoryAndRemainsTerminalAfterRestore() throws Exception {
        WorkflowCheckpointStore store = store(false);
        var clock = new WorkflowActiveRecoveryTest.MutableClock();
        var work = new WorkflowActiveRecoveryTest.BlockingWork();
        try (var driver = Executors.newVirtualThreadPerTaskExecutor();
             WorkflowGraphTestSupport first = new WorkflowGraphTestSupport(clock, Executors.newVirtualThreadPerTaskExecutor(), work);
             WorkflowGraphTestSupport second = harness(clock)) {
            WorkflowGraphRun original = start(first, store, first.fixture("sequential"), null, Set.of());
            first.executor.tick(original);
            var old = driver.submit(() -> ignoreFence(() -> first.executor.tick(original)));
            assertTrue(work.entered.await(5, TimeUnit.SECONDS));
            clock.advance(15001);
            WorkflowGraphRun recovered = second.executor.recover(original.getContext().getRunId(), second.callback, store);
            recovered.cancel();
            WorkflowGraphRun terminal = second.executor.restore(store.get(original.getContext().getRunId()), second.callback, store);
            assertEquals(WorkflowGraphRun.Status.CANCELLED, terminal.status());
            assertEquals(NodeActivation.Status.INTERRUPTED, terminal.getContext().executions().getLast().status());
            assertEquals(1, terminal.snapshot().recovery().incidents().size());
            work.release.countDown();
            old.get(5, TimeUnit.SECONDS);
        } finally {
            work.release.countDown();
        }
    }
}
