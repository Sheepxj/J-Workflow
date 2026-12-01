package com.iflytek.astron.workflow.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.iflytek.astron.workflow.controller.WorkflowRunController;
import com.iflytek.astron.workflow.engine.constants.NodeExecStatusEnum;
import com.iflytek.astron.workflow.engine.constants.NodeTypeEnum;
import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.NodeState;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.domain.callbacks.LLMGenerate;
import com.iflytek.astron.workflow.engine.execution.WorkflowExecutionLimits;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphExecutor;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunEvent;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunService;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunSnapshot;
import com.iflytek.astron.workflow.engine.metrics.WorkflowMetrics;
import com.iflytek.astron.workflow.engine.node.NodeExecutor;
import com.iflytek.astron.workflow.engine.node.AbstractNodeExecutor;
import com.iflytek.astron.workflow.engine.node.StreamCallback;
import com.iflytek.astron.workflow.engine.node.callback.SseStreamCallback;
import com.iflytek.astron.workflow.engine.util.SseVirtualThreadExecutor;
import com.iflytek.astron.workflow.engine.util.WorkflowStreamVirtualThreadExecutor;
import com.iflytek.astron.workflow.flow.service.WorkflowService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class WorkflowRunApiTest {
    @Test
    void originalDslCanOptIntoParallelBatchesThroughTheRunApi() throws Exception {
        try (Fixture fixture = new Fixture()) {
            ObjectNode request = fixture.request("parallel-fork");
            request.set("definition", fixture.mapper.valueToTree(WorkflowParallelGraphTest.withTail(false)));
            request.put("parallel", true).putArray("breakpoints").add(WorkflowParallelGraphTest.TAIL);
            String id = fixture.start(request);
            fixture.awaitState(id, WorkflowGraphRun.Status.PAUSED);
            fixture.mvc.perform(get("/api/workflow/runs/{id}", id)).andExpect(status().isOk())
                    .andExpect(jsonPath("$.parallel.enabled").value(true))
                    .andExpect(jsonPath("$.parallel.batch.branches[0].arrived").value(true))
                    .andExpect(jsonPath("$.parallel.batch.branches[1].token.targetNodeId").value(WorkflowParallelGraphTest.TAIL));
            fixture.mvc.perform(post("/api/workflow/runs/{id}/resume", id)).andExpect(status().isAccepted());
            fixture.awaitState(id, WorkflowGraphRun.Status.SUCCEEDED);
            assertEquals("Result: seed", fixture.runs.get(id).outputs().get("content"));
            var crossing = ((ObjectNode) request.get("definition")).withArray("edges").addObject();
            crossing.put("sourceNodeId", WorkflowParallelGraphTest.LEFT).put("targetNodeId", WorkflowParallelGraphTest.RIGHT);
            fixture.mvc.perform(post("/api/workflow/runs").contentType(MediaType.APPLICATION_JSON).content(request.toString()))
                    .andExpect(status().isBadRequest()).andExpect(jsonPath("$.code").value(1102));
        }
    }

    @Test
    void originalDslRunsThroughTheHttpContractWithPerActivationBreakpointsAndEventCursors() throws Exception {
        try (Fixture fixture = new Fixture()) {
            ObjectNode request = fixture.request("branch-cycle");
            request.putArray("breakpoints").add("spark-llm::generate");
            String id = fixture.start(request);
            List<String> executions = new ArrayList<>();
            for (int round = 1; round <= 3; round++) {
                fixture.awaitState(id, WorkflowGraphRun.Status.PAUSED);
                WorkflowRunSnapshot snapshot = fixture.runs.get(id);
                executions.add(snapshot.breakpointExecutionId());
                fixture.mvc.perform(get("/api/workflow/runs/{id}", id)).andExpect(status().isOk())
                        .andExpect(jsonPath("$.status").value("PAUSED"))
                        .andExpect(jsonPath("$.breakpointExecutionId").value(snapshot.breakpointExecutionId()))
                        .andExpect(jsonPath("$.physicalAttempts").value(0));
                fixture.mvc.perform(post("/api/workflow/runs/{id}/pause", id)).andExpect(status().isAccepted());
                fixture.mvc.perform(post("/api/workflow/runs/{id}/resume", id)).andExpect(status().isAccepted());
            }
            fixture.awaitState(id, WorkflowGraphRun.Status.SUCCEEDED);
            fixture.mvc.perform(get("/api/workflow/runs/{id}", id)).andExpect(status().isOk())
                    .andExpect(jsonPath("$.outputs.content").value("Result: PASS"))
                    .andExpect(jsonPath("$.executions.length()").value(8));
            assertEquals(3, executions.stream().distinct().count());
            fixture.mvc.perform(get("/api/workflow/runs/{id}/events", id).param("after", "1").param("limit", "2"))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.length()").value(2))
                    .andExpect(jsonPath("$[0].sequence").value(2)).andExpect(jsonPath("$[0].runId").value(id));
            fixture.mvc.perform(post("/api/workflow/runs/{id}/resume", id)).andExpect(status().isConflict());
        }
    }

    @Test
    void flowIdUsesTheExistingLoaderAndChatOverrideDoesNotMutateItsDefinition() throws Exception {
        try (Fixture fixture = new Fixture()) {
            WorkflowDSL source = fixture.harness.fixture("sequential");
            String originalChat = source.getUuid();
            when(fixture.definitions.getWorkflowDSL("stored")).thenReturn(source);
            ObjectNode request = fixture.mapper.createObjectNode();
            request.put("flow_id", "stored").put("chatId", "override");
            request.putObject("inputs").put("text", "loaded");
            String id = fixture.start(request);
            fixture.awaitState(id, WorkflowGraphRun.Status.SUCCEEDED);
            assertEquals("Result: loaded", fixture.runs.get(id).outputs().get("content"));
            assertEquals("override", fixture.runs.get(id).chatId());
            assertEquals(originalChat, source.getUuid());
            verify(fixture.definitions).getWorkflowDSL("stored");
            when(fixture.definitions.getWorkflowDSL("missing")).thenThrow(new IllegalArgumentException("missing"));
            request.put("flow_id", "missing");
            fixture.mvc.perform(post("/api/workflow/runs").contentType(MediaType.APPLICATION_JSON)
                    .content(request.toString())).andExpect(status().isNotFound());
        }
    }

    @Test
    void pauseIsAnAcceptedRequestAndPausingCannotResumeUntilTheCallConverges() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (Fixture fixture = new Fixture(blocking(entered, release))) {
            String id = fixture.start(fixture.request("sequential"));
            try {
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                fixture.mvc.perform(post("/api/workflow/runs/{id}/pause", id)).andExpect(status().isAccepted());
                fixture.mvc.perform(get("/api/workflow/runs/{id}", id)).andExpect(status().isOk())
                        .andExpect(jsonPath("$.status").value("PAUSING"));
                fixture.mvc.perform(post("/api/workflow/runs/{id}/resume", id)).andExpect(status().isConflict());
                release.countDown();
                fixture.awaitState(id, WorkflowGraphRun.Status.PAUSED);
                assertEquals(2, fixture.runs.get(id).executions().size());
                assertEquals(1, fixture.runs.get(id).pending().size());
                fixture.mvc.perform(post("/api/workflow/runs/{id}/resume", id)).andExpect(status().isAccepted());
                fixture.awaitState(id, WorkflowGraphRun.Status.SUCCEEDED);
                assertEquals(3, fixture.runs.get(id).executions().size());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void invalidRequestsAndUnknownRunsReturnDefinedHttpErrors() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.mvc.perform(post("/api/workflow/runs").contentType(MediaType.APPLICATION_JSON).content("{}"))
                    .andExpect(status().isBadRequest());
            ObjectNode request = fixture.request("sequential");
            request.put("flowId", "both");
            fixture.mvc.perform(post("/api/workflow/runs").contentType(MediaType.APPLICATION_JSON).content(request.toString()))
                    .andExpect(status().isBadRequest());
            request.remove("flowId");
            request.putArray("breakpoints").add("missing");
            fixture.mvc.perform(post("/api/workflow/runs").contentType(MediaType.APPLICATION_JSON).content(request.toString()))
                    .andExpect(status().isBadRequest());
            request.putArray("breakpoints").addNull();
            fixture.mvc.perform(post("/api/workflow/runs").contentType(MediaType.APPLICATION_JSON).content(request.toString()))
                    .andExpect(status().isBadRequest());
            fixture.mvc.perform(get("/api/workflow/runs/missing")).andExpect(status().isNotFound());
            for (String action : List.of("pause", "resume", "cancel")) {
                fixture.mvc.perform(post("/api/workflow/runs/missing/" + action)).andExpect(status().isNotFound());
            }
            String id = fixture.start(fixture.request("sequential"));
            fixture.awaitState(id, WorkflowGraphRun.Status.SUCCEEDED);
            fixture.mvc.perform(get("/api/workflow/runs/{id}/events", id).param("after", "-1"))
                    .andExpect(status().isBadRequest());
            fixture.mvc.perform(get("/api/workflow/runs/{id}/events", id).param("limit", "1001"))
                    .andExpect(status().isBadRequest());
            fixture.mvc.perform(get("/api/workflow/runs/{id}/events", id).param("limit", "0"))
                    .andExpect(status().isBadRequest());
        }
    }

    @Test
    void cancelIsIndependentOfPauseAndTerminalRecordsRemainQueryable() throws Exception {
        try (Fixture fixture = new Fixture()) {
            ObjectNode request = fixture.request("branch-cycle");
            request.putArray("breakpoints").add("spark-llm::generate");
            String id = fixture.start(request);
            fixture.awaitState(id, WorkflowGraphRun.Status.PAUSED);
            fixture.mvc.perform(post("/api/workflow/runs/{id}/cancel", id)).andExpect(status().isAccepted());
            fixture.mvc.perform(post("/api/workflow/runs/{id}/cancel", id)).andExpect(status().isAccepted());
            fixture.mvc.perform(get("/api/workflow/runs/{id}", id)).andExpect(status().isOk())
                    .andExpect(jsonPath("$.status").value("CANCELLED"))
                    .andExpect(jsonPath("$.executions[1].status").value("CANCELLED"));
            fixture.mvc.perform(post("/api/workflow/runs/{id}/resume", id)).andExpect(status().isConflict());
            assertEquals(0, fixture.harness.modelCalls.get());
            assertTrue(fixture.runs.events(id, 0, 1000).stream().anyMatch(event -> event.type() == WorkflowRunEvent.Type.RUN_CANCELLED));
        }
    }

    @Test
    void failedOriginalNodeResultsAndAttemptsCanBeSerializedAndQueried() throws Exception {
        try (Fixture fixture = new Fixture()) {
            String id = fixture.start(fixture.request("interrupt"));
            fixture.awaitState(id, WorkflowGraphRun.Status.FAILED);
            fixture.mvc.perform(get("/api/workflow/runs/{id}", id)).andExpect(status().isOk())
                    .andExpect(jsonPath("$.status").value("FAILED"))
                    .andExpect(jsonPath("$.errorCode").value(1001))
                    .andExpect(jsonPath("$.executions[1].attempts[0].status").value("FAILED"));
        }
    }

    @Test
    void sseCompletionClosesConnectionResourcesWithoutCancellingTheManagedRun() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (Fixture fixture = new Fixture(blocking(entered, release))) {
            SseVirtualThreadExecutor writers = new SseVirtualThreadExecutor(new WorkflowMetrics(fixture.registry));
            SseEmitter emitter = mock(SseEmitter.class);
            SseStreamCallback observer = new SseStreamCallback(emitter, writers);
            try {
                String id = fixture.runs.start(fixture.harness.fixture("sequential"), Map.of("text", "seed"), null, Set.of(), observer);
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                ArgumentCaptor<Runnable> completion = ArgumentCaptor.forClass(Runnable.class);
                verify(emitter).onCompletion(completion.capture());
                completion.getValue().run();
                assertTrue(observer.awaitTermination(2, TimeUnit.SECONDS));
                assertEquals(0, fixture.registry.get("sse.connections.active").gauge().value());
                assertEquals(WorkflowGraphRun.Status.RUNNING, fixture.runs.get(id).status());
                release.countDown();
                fixture.awaitState(id, WorkflowGraphRun.Status.SUCCEEDED);
                assertEquals("Result: accepted", fixture.runs.get(id).outputs().get("content"));
                assertEquals(3, fixture.runs.get(id).executions().size());
                assertEquals(WorkflowRunEvent.Type.RUN_SUCCEEDED, fixture.runs.events(id, 0, 1000).getLast().type());
            } finally {
                release.countDown();
                observer.abort();
                writers.destroy();
            }
        }
    }

    @Test
    void aFailedStreamConsumerCannotFailTheRunOrStopIndependentEventQueries() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch disconnected = new CountDownLatch(1);
        try (Fixture fixture = new Fixture(blocking(entered, release))) {
            String id = fixture.runs.start(fixture.harness.fixture("sequential"), Map.of("text", "seed"), null, Set.of(), (type, data) -> {
                disconnected.countDown();
                throw new IllegalStateException("consumer disconnected");
            });
            try {
                assertTrue(disconnected.await(2, TimeUnit.SECONDS));
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                assertEquals(WorkflowGraphRun.Status.RUNNING, fixture.runs.get(id).status());
                assertFalse(fixture.runs.events(id, 0, 1000).isEmpty());
                release.countDown();
                fixture.awaitState(id, WorkflowGraphRun.Status.SUCCEEDED);
                assertEquals("Result: accepted", fixture.runs.get(id).outputs().get("content"));
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void immediateResumeAtRepeatedPauseBoundariesDoesNotLoseTheDriverWakeup() throws Exception {
        try (Fixture fixture = new Fixture()) {
            List<String> responses = new ArrayList<>(Collections.nCopies(19, "RETRY"));
            responses.add("PASS");
            fixture.harness.responses(responses.toArray(String[]::new));
            String id = fixture.runs.start(fixture.harness.fixture("branch-cycle"), Map.of("text", "seed"),
                    new WorkflowExecutionLimits(20, 42, 15000), Set.of("spark-llm::generate"), (type, data) -> { });
            for (int round = 0; round < 20; round++) {
                fixture.awaitState(id, WorkflowGraphRun.Status.PAUSED);
                assertEquals(round, fixture.harness.modelCalls.get());
                fixture.runs.resume(id);
            }
            fixture.awaitState(id, WorkflowGraphRun.Status.SUCCEEDED);
            assertEquals(20, fixture.harness.modelCalls.get());
            assertEquals(42, fixture.runs.get(id).executions().size());
        }
    }

    @Test
    void driverOverloadReturns503AndClosesTheCreatedStreamConsumer() throws Exception {
        ExecutorService rejected = Executors.newSingleThreadExecutor();
        rejected.shutdown();
        try (Fixture fixture = new Fixture(rejected)) {
            fixture.mvc.perform(post("/api/workflow/runs").contentType(MediaType.APPLICATION_JSON)
                    .content(fixture.request("sequential").toString())).andExpect(status().isServiceUnavailable());
            await(() -> fixture.registry.get("workflow.stream.virtual.threads").gauge().value() == 0);
        }
    }

    @Test
    void springWiresTheRunServiceAndControllerToTheExistingGraphExecutor() throws Exception {
        try (Fixture fixture = new Fixture(); AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.registerBean(WorkflowGraphExecutor.class, () -> fixture.harness.executor, bean -> bean.setDestroyMethodName(""));
            context.registerBean(WorkflowService.class, () -> fixture.definitions);
            context.registerBean(WorkflowStreamVirtualThreadExecutor.class, () -> fixture.streams, bean -> bean.setDestroyMethodName(""));
            context.register(WorkflowRunService.class, WorkflowRunController.class);
            context.refresh();
            WorkflowRunController controller = context.getBean(WorkflowRunController.class);
            String id = controller.start(new WorkflowRunController.StartRequest(fixture.harness.fixture("sequential"),
                    null, null, Map.of("text", "spring"), null, Set.of())).getBody().get("runId");
            await(() -> controller.get(id).status() == WorkflowGraphRun.Status.SUCCEEDED);
            assertEquals("Result: spring", controller.get(id).outputs().get("content"));
        }
    }

    @Test
    void managedPauseDoesNotEndTheLegacyStreamAndTerminalLifecycleFinishesExactlyOnce() throws Exception {
        try (Fixture fixture = new Fixture()) {
            List<LLMGenerate> frames = new CopyOnWriteArrayList<>();
            List<String> eventTypes = new CopyOnWriteArrayList<>();
            AtomicInteger finishes = new AtomicInteger();
            CountDownLatch finished = new CountDownLatch(1);
            StreamCallback observer = new StreamCallback() {
                @Override
                public void callback(String eventType, Object data) {
                    eventTypes.add(eventType);
                    if (data instanceof LLMGenerate frame) {
                        frames.add(frame);
                    }
                }

                @Override
                public void finished() {
                    finishes.incrementAndGet();
                    finished.countDown();
                }
            };
            String id = fixture.runs.start(fixture.harness.fixture("branch-cycle"), Map.of("text", "seed"),
                    null, Set.of("spark-llm::generate"), observer);
            for (int round = 0; round < 3; round++) {
                fixture.awaitState(id, WorkflowGraphRun.Status.PAUSED);
                assertEquals(1, finished.getCount());
                assertTrue(frames.stream().noneMatch(frame -> "flow_end".equals(frame.getWorkflowStep().getNode().getAliasName())));
                fixture.runs.resume(id);
            }
            fixture.awaitState(id, WorkflowGraphRun.Status.SUCCEEDED);
            assertTrue(finished.await(2, TimeUnit.SECONDS));
            assertEquals(1, finishes.get());
            assertEquals(1, frames.stream().filter(frame -> "flow_start".equals(frame.getWorkflowStep().getNode().getAliasName())).count());
            assertEquals(1, frames.stream().filter(frame -> "flow_end".equals(frame.getWorkflowStep().getNode().getAliasName())).count());
            assertEquals("flow_start", frames.getFirst().getWorkflowStep().getNode().getAliasName());
            assertEquals("flow_end", frames.getLast().getWorkflowStep().getNode().getAliasName());
            assertTrue(eventTypes.stream().allMatch("stream"::equals));
            assertEquals("seed", fixture.runs.get(id).variables().get("node-start::s").get("text"));
            assertEquals("Result: PASS", fixture.runs.get(id).variables().get("node-end::e").get("content"));
        }
    }

    private static NodeExecutor blocking(CountDownLatch entered, CountDownLatch release) {
        return new AbstractNodeExecutor() {
            @Override
            public NodeTypeEnum getNodeType() {
                return NodeTypeEnum.MOCK;
            }

            @Override
            protected NodeRunResult executeNode(NodeState state, Map<String, Object> inputs) throws InterruptedException {
                entered.countDown();
                release.await();
                NodeRunResult result = new NodeRunResult();
                result.setOutputs(Map.of("output", "accepted"));
                result.setStatus(NodeExecStatusEnum.SUCCESS);
                return result;
            }
        };
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(2);
        }
        assertTrue(condition.getAsBoolean());
    }

    private static final class Fixture implements AutoCloseable {
        private final WorkflowGraphTestSupport harness;
        private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
        private final WorkflowService definitions = mock(WorkflowService.class);
        private final WorkflowStreamVirtualThreadExecutor streams = new WorkflowStreamVirtualThreadExecutor(new WorkflowMetrics(registry));
        private final WorkflowRunService runs;
        private final MockMvc mvc;
        private final ObjectMapper mapper = new ObjectMapper();

        private Fixture(NodeExecutor... replacements) throws Exception {
            this(Executors.newVirtualThreadPerTaskExecutor(), replacements);
        }

        private Fixture(ExecutorService drivers, NodeExecutor... replacements) throws Exception {
            harness = new WorkflowGraphTestSupport(replacements);
            runs = new WorkflowRunService(harness.executor, definitions, streams, drivers);
            mvc = MockMvcBuilders.standaloneSetup(new WorkflowRunController(runs)).build();
        }

        private ObjectNode request(String name) throws Exception {
            ObjectNode request = mapper.createObjectNode();
            request.set("definition", mapper.valueToTree(harness.fixture(name)));
            request.putObject("inputs").put("text", "seed");
            return request;
        }

        private String start(ObjectNode request) throws Exception {
            String response = mvc.perform(post("/api/workflow/runs").contentType(MediaType.APPLICATION_JSON)
                    .content(request.toString())).andExpect(status().isAccepted()).andReturn().getResponse().getContentAsString();
            JsonNode result = mapper.readTree(response);
            return result.get("runId").asText();
        }

        private void awaitState(String id, WorkflowGraphRun.Status state) throws InterruptedException {
            await(() -> runs.get(id).status() == state);
        }

        @Override
        public void close() {
            runs.close();
            streams.destroy();
            harness.close();
            registry.close();
        }
    }
}
