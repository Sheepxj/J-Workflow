package com.iflytek.astron.workflow.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.iflytek.astron.workflow.controller.WorkflowChatGateway;
import com.iflytek.astron.workflow.controller.WorkflowController;
import com.iflytek.astron.workflow.controller.WorkflowDebugController;
import com.iflytek.astron.workflow.controller.WorkflowFrontendController;
import com.iflytek.astron.workflow.controller.WorkflowRunController;
import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.NodeState;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointCodec;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunService;
import com.iflytek.astron.workflow.engine.integration.model.LlmChatHistory;
import com.iflytek.astron.workflow.engine.metrics.WorkflowMetrics;
import com.iflytek.astron.workflow.engine.node.NodeExecutor;
import com.iflytek.astron.workflow.engine.node.impl.mock.MockNodeExecutor;
import com.iflytek.astron.workflow.engine.util.SseVirtualThreadExecutor;
import com.iflytek.astron.workflow.engine.util.WorkflowExecutor;
import com.iflytek.astron.workflow.engine.util.WorkflowStreamVirtualThreadExecutor;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import com.iflytek.astron.workflow.flow.entity.WorkflowEntity;
import com.iflytek.astron.workflow.flow.mapper.WorkflowMapper;
import com.iflytek.astron.workflow.flow.service.WorkflowService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.AsyncEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockAsyncContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class WorkflowChatIntegrationTest {
    @ParameterizedTest
    @CsvSource({
            "/api/workflow/chat,inputs,chatId,false",
            "/api/v1/workflow/chat/stream,parameters,chatId,true",
            "/workflow/v1/debug/chat/completions,parameters,uid,false"
    })
    void originalChatBodiesAndOrderedSseFramesWorkInEnhancedMode(String path, String inputs, String chat, boolean frontend) throws Exception {
        try (Fixture fixture = new Fixture("legacy")) {
            fixture.load("sequential");
            MvcResult opened = fixture.open(path, inputs, chat, "enhanced");
            String id = runId(opened);
            List<SseEvent> frames = fixture.complete(opened);
            List<SseEvent> stream = frames.stream().filter(event -> event.name().equals("stream")).toList();
            assertEquals("flow_start", alias(stream.getFirst().data()));
            assertEquals("flow_end", alias(stream.getLast().data()));
            assertTrue(stream.stream().anyMatch(event -> event.data().toString().contains("Result: seed")));
            assertTrue(stream.stream().allMatch(event -> event.data().has("choices")));
            assertEquals(frontend ? "workflow_complete" : "stream", frames.getLast().name());
            fixture.http.perform(get("/api/workflow/runs/{id}", id)).andExpect(status().isOk())
                    .andExpect(jsonPath("$.chatId").value("http-chat"))
                    .andExpect(jsonPath("$.implementation").value("legacy-control-flow"))
                    .andExpect(jsonPath("$.outputs.content").value("Result: seed"));
            verify(fixture.mapper).selectOne(any());
            verifyNoInteractions(fixture.legacy);
        }
    }

    @Test
    void configuredEnhancedChatRunsTheOriginalCycleAndRetainsModelHistory() throws Exception {
        try (Fixture fixture = new Fixture("enhanced")) {
            fixture.load("branch-cycle");
            MvcResult opened = fixture.open("/api/workflow/chat", "inputs", "chatId", null);
            String id = runId(opened);
            assertTrue(fixture.complete(opened).stream().anyMatch(event -> event.data().toString().contains("Result: PASS")));
            assertEquals(List.of(0, 1, 2), fixture.harness.requests.stream().map(item -> item.getHistory().size()).toList());
            assertEquals(3, fixture.runs.get(id).executions().stream().filter(item -> item.nodeId().equals("spark-llm::generate")).count());
            fixture.http.perform(get("/api/workflow/runs/{id}/events", id).param("after", "1").param("limit", "2"))
                    .andExpect(status().isOk()).andExpect(jsonPath("$[0].sequence").value(2)).andExpect(jsonPath("$[1].sequence").value(3));
            verifyNoInteractions(fixture.legacy);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"plugin", "knowledge"})
    void enhancedChatUsesTheOriginalBusinessNodesAndPublishesTheirOutput(String fixtureName) throws Exception {
        try (Fixture fixture = new Fixture("enhanced")) {
            fixture.load(fixtureName);
            MvcResult opened = fixture.open("/api/workflow/chat", "inputs", "chatId", null);
            String id = runId(opened);
            fixture.complete(opened);
            var run = fixture.runs.get(id);
            assertEquals(WorkflowGraphRun.Status.SUCCEEDED, run.status());
            assertTrue((fixtureName.equals("plugin") ? run.outputs().toString().contains("tool-output")
                    : run.outputs().toString().contains("accepted")));
            assertEquals(3, run.executions().size());
            verifyNoInteractions(fixture.legacy);
        }
    }

    @Test
    void explicitLegacyOverrideReturnsTheOriginalFramesWithoutCreatingAManagedRun() throws Exception {
        try (Fixture fixture = new Fixture("enhanced")) {
            fixture.load("sequential");
            MvcResult opened = fixture.open("/api/workflow/chat", "inputs", "chatId", "legacy");
            assertNull(opened.getResponse().getHeader(WorkflowChatGateway.RUN_ID_HEADER));
            List<SseEvent> frames = fixture.complete(opened);
            assertEquals("flow_start", alias(frames.getFirst().data()));
            assertEquals("flow_end", alias(frames.getLast().data()));
            verify(fixture.legacy).execute(any(), any(), any(), any());
        }
    }

    @Test
    void unsupportedEnhancedGraphFailsOnItsOwnPathAndUnknownSelectorIsRejected() throws Exception {
        try (Fixture fixture = new Fixture("legacy")) {
            WorkflowDSL unsupported = fixture.harness.fixture("sequential");
            unsupported.setEdges(List.of());
            fixture.store(unsupported);
            MvcResult invalid = fixture.open("/api/workflow/chat", "inputs", "chatId", "enhanced");
            assertInstanceOf(NodeCustomException.class, invalid.getAsyncResult(8000));
            assertNull(invalid.getResponse().getHeader(WorkflowChatGateway.RUN_ID_HEADER));
            fixture.http.perform(post("/api/workflow/chat").header(WorkflowChatGateway.ENGINE_HEADER, "v2")
                    .contentType(MediaType.APPLICATION_JSON).content("{\"flow_id\":\"123\"}")).andExpect(status().isBadRequest());
            verifyNoInteractions(fixture.legacy);
        }
    }

    @Test
    void frontendRetainsItsErrorEventAfterAStartedRunFails() throws Exception {
        try (Fixture fixture = new Fixture("enhanced")) {
            fixture.load("interrupt");
            MvcResult opened = fixture.open("/api/v1/workflow/chat/stream", "parameters", "chatId", null);
            String id = runId(opened);
            assertInstanceOf(NodeCustomException.class, opened.getAsyncResult(8000));
            String stream = opened.getResponse().getContentAsString();
            assertTrue(stream.contains("event:error"));
            assertFalse(stream.contains("event:workflow_complete"));
            assertEquals(WorkflowGraphRun.Status.FAILED, fixture.runs.get(id).status());
        }
    }

    @Test
    void servletTimeoutReleasesSseWhileTheSameRunCanPauseAndResume() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        MockNodeExecutor blocking = new MockNodeExecutor() {
            @Override
            protected NodeRunResult executeNode(NodeState state, Map<String, Object> inputs) {
                entered.countDown();
                WorkflowParallelGraphTest.awaitLatch(release);
                return super.executeNode(state, inputs);
            }
        };
        try (Fixture fixture = new Fixture("enhanced", blocking)) {
            try {
                fixture.load("sequential");
                MvcResult opened = fixture.open("/api/workflow/chat", "inputs", "chatId", null);
                String id = runId(opened);
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var async = (MockAsyncContext) opened.getRequest().getAsyncContext();
                for (var listener : async.getListeners()) {
                    listener.onTimeout(new AsyncEvent(async));
                }
                WorkflowParallelGraphTest.await(() -> fixture.registry.get("sse.connections.active").gauge().value() == 0);
                assertEquals(WorkflowGraphRun.Status.RUNNING, fixture.runs.get(id).status());
                fixture.http.perform(post("/api/workflow/runs/{id}/pause", id)).andExpect(status().isAccepted());
                fixture.http.perform(post("/api/workflow/runs/{id}/pause", id)).andExpect(status().isAccepted());
                release.countDown();
                WorkflowParallelGraphTest.await(() -> fixture.runs.get(id).status() == WorkflowGraphRun.Status.PAUSED);
                fixture.http.perform(post("/api/workflow/runs/{id}/resume", id)).andExpect(status().isAccepted());
                WorkflowParallelGraphTest.await(() -> fixture.runs.get(id).status() == WorkflowGraphRun.Status.SUCCEEDED);
                assertEquals("Result: seed", fixture.runs.get(id).outputs().get("content"));
                assertEquals(1, fixture.runs.get(id).executions().stream().filter(item -> item.nodeId().equals("mock::work")).count());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void nodeDebugStillReturnsItsSynchronousResultWithEnhancedChatConfigured() throws Exception {
        try (Fixture fixture = new Fixture("enhanced")) {
            var source = fixture.harness.fixture("parallel-fork");
            var definition = new WorkflowDSL(source.getFlowId(), source.getUuid(), List.of(source.findNodeById("mock::left")), List.of());
            fixture.http.perform(post("/workflow/v1/node/debug").header(WorkflowChatGateway.ENGINE_HEADER, "enhanced")
                            .contentType(MediaType.APPLICATION_JSON).content(fixture.json.writeValueAsString(Map.of("id", "123", "data", definition))))
                    .andExpect(status().isOk()).andExpect(request().asyncNotStarted())
                    .andExpect(jsonPath("$.data.node_id").value("mock::left"));
            verifyNoInteractions(fixture.mapper);
        }
    }

    private static String runId(MvcResult opened) {
        String id = opened.getResponse().getHeader(WorkflowChatGateway.RUN_ID_HEADER);
        assertNotNull(id);
        return id;
    }

    private static String alias(JsonNode frame) {
        JsonNode info = frame.path("workflow_step").path("node");
        return info.path("alias_name").asText(info.path("aliasName").asText());
    }

    private record SseEvent(String name, JsonNode data) {
    }

    private static final class Fixture implements AutoCloseable {
        private final ObjectMapper json = new ObjectMapper();
        private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
        private final WorkflowMetrics metrics = new WorkflowMetrics(registry);
        private final SseVirtualThreadExecutor sse = new SseVirtualThreadExecutor(metrics);
        private final WorkflowStreamVirtualThreadExecutor streams = new WorkflowStreamVirtualThreadExecutor(metrics);
        private final WorkflowExecutor requests = new WorkflowExecutor(registry, metrics);
        private final WorkflowMapper mapper = mock(WorkflowMapper.class);
        private final WorkflowGraphTestSupport harness;
        private final WorkflowRunService runs;
        private final WorkflowEngine legacy;
        private final MockMvc http;

        private Fixture(String configuredEngine, NodeExecutor... replacements) throws Exception {
            harness = new WorkflowGraphTestSupport(replacements);
            var loader = new WorkflowService(mapper);
            runs = new WorkflowRunService(harness.executor, loader, streams);
            legacy = spy(new WorkflowEngine(harness.executors, streams));
            var gateway = new WorkflowChatGateway(loader, legacy, runs, sse, requests, configuredEngine);
            var debug = new WorkflowEngineNodeDebug(legacy, harness.executors, streams);
            http = MockMvcBuilders.standaloneSetup(new WorkflowController(gateway), new WorkflowFrontendController(gateway),
                    new WorkflowDebugController(debug, gateway), new WorkflowRunController(runs)).build();
        }

        private void load(String name) throws Exception {
            store(harness.fixture(name));
        }

        private void store(WorkflowDSL workflow) throws Exception {
            WorkflowEntity entity = new WorkflowEntity();
            entity.setData(json.writeValueAsString(Map.of("data", WorkflowCheckpointCodec.definitionJson(workflow))));
            when(mapper.selectOne(any())).thenReturn(entity);
        }

        private MvcResult open(String path, String inputs, String chat, String engine) throws Exception {
            var request = post(path).contentType(MediaType.APPLICATION_JSON).accept(MediaType.TEXT_EVENT_STREAM)
                    .content(json.writeValueAsString(Map.of("flow_id", "123", inputs, Map.of("text", "seed"), chat, "http-chat", "regen", false)));
            if (engine != null) {
                request.header(WorkflowChatGateway.ENGINE_HEADER, engine);
            }
            return http.perform(request).andExpect(request().asyncStarted()).andReturn();
        }

        private List<SseEvent> complete(MvcResult opened) throws Exception {
            opened.getAsyncResult(8000);
            String body = http.perform(asyncDispatch(opened)).andExpect(status().isOk())
                    .andExpect(content().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM)).andReturn().getResponse().getContentAsString();
            List<SseEvent> events = new ArrayList<>();
            String name = null;
            for (String line : body.split("\\R")) {
                if (line.startsWith("event:")) {
                    name = line.substring(6).strip();
                } else if (line.startsWith("data:")) {
                    events.add(new SseEvent(name, json.readTree(line.substring(5).strip())));
                }
            }
            return events;
        }

        @Override
        public void close() {
            runs.close();
            requests.destroy();
            sse.destroy();
            streams.destroy();
            harness.close();
            LlmChatHistory.clearHistory("http-chat", "spark-llm::generate");
            registry.close();
        }
    }
}
