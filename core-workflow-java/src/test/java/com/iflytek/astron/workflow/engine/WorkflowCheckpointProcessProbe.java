package com.iflytek.astron.workflow.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.iflytek.astron.workflow.engine.execution.JdbcWorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.NodeActivation;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpoint;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointCodec;
import com.iflytek.astron.workflow.engine.execution.WorkflowExecutionLimits;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunService;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunSnapshot;
import com.iflytek.astron.workflow.engine.integration.model.bo.LlmReqBo;
import com.iflytek.astron.workflow.engine.integration.model.bo.LlmResVo;
import com.iflytek.astron.workflow.engine.metrics.WorkflowMetrics;
import com.iflytek.astron.workflow.engine.util.WorkflowStreamVirtualThreadExecutor;
import com.iflytek.astron.workflow.flow.service.WorkflowService;
import org.springframework.ai.chat.metadata.Usage;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public final class WorkflowCheckpointProcessProbe {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private WorkflowCheckpointProcessProbe() {
    }

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 2) {
            throw new IllegalArgumentException("Expected phase and verification output directory");
        }
        Path output = Path.of(arguments[1]).toAbsolutePath().normalize();
        Files.createDirectories(output);
        DriverManagerDataSource source = new DriverManagerDataSource();
        source.setDriverClassName("com.mysql.cj.jdbc.Driver");
        source.setUrl(required("P4_JDBC_URL"));
        source.setUsername(required("P4_JDBC_USERNAME"));
        source.setPassword(System.getenv().getOrDefault("P4_JDBC_PASSWORD", ""));
        WorkflowCheckpointCodec codec = new WorkflowCheckpointCodec();
        JdbcWorkflowCheckpointStore store = new JdbcWorkflowCheckpointStore(source, codec, true);
        if (arguments[0].equals("cleanup")) {
            WorkflowCheckpoint before = codec.decode(Files.readString(output.resolve("before-checkpoint.json"), StandardCharsets.UTF_8));
            int deleted = new JdbcTemplate(source).update("DELETE FROM workflow_graph_run WHERE run_id=?", before.runId());
            write(output.resolve("cleanup.json"), Map.of("runId", before.runId(), "deleted", deleted));
            return;
        }
        WorkflowStreamVirtualThreadExecutor streams = new WorkflowStreamVirtualThreadExecutor(mock(WorkflowMetrics.class));
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport();
             WorkflowRunService runs = new WorkflowRunService(harness.executor, mock(WorkflowService.class), streams,
                     Executors.newVirtualThreadPerTaskExecutor(), store)) {
            Usage usage = mock(Usage.class);
            when(usage.getPromptTokens()).thenReturn(7);
            when(usage.getCompletionTokens()).thenReturn(5);
            when(usage.getTotalTokens()).thenReturn(12);
            doAnswer(invocation -> {
                LlmReqBo request = invocation.getArgument(0);
                harness.requests.add(request);
                harness.modelCalls.incrementAndGet();
                return new LlmResVo(usage, request.getHistory().size() >= 2 ? "PASS" : "RETRY", "checked");
            }).when(harness.models).chatCompletion(any(), any());
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("pid", ProcessHandle.current().pid());
            result.put("mysqlVersion", new JdbcTemplate(source).queryForObject("SELECT VERSION()", String.class));
            if (arguments[0].equals("create")) {
                String id = runs.start(harness.fixture("branch-cycle"), Map.of("text", "seed"),
                        new WorkflowExecutionLimits(10, 100, 300000), Set.of("if-else::check"), (type, data) -> { });
                await(runs, id, WorkflowGraphRun.Status.PAUSED);
                runs.resume(id);
                WorkflowRunSnapshot paused = await(runs, id, WorkflowGraphRun.Status.PAUSED);
                require(paused.executions().stream().filter(value -> value.nodeId().equals("spark-llm::generate")).count() == 2,
                        "Expected two accepted model activations");
                WorkflowCheckpoint saved = store.get(id);
                require(saved.context().histories().get("spark-llm::generate").size() == 2, "Missing model history");
                require(saved.context().executions().getLast().status() == NodeActivation.Status.READY, "Expected a ready IF_ELSE activation");
                Files.writeString(output.resolve("before-checkpoint.json"), codec.encode(saved), StandardCharsets.UTF_8);
                write(output.resolve("before-run.json"), paused);
                result.put("runId", id);
                result.put("status", paused.status());
                result.put("revision", paused.revision());
                result.put("executionIds", paused.executions().stream().map(NodeActivation::executionId).toList());
                result.put("completedActivations", paused.executions().stream().filter(value -> value.status() == NodeActivation.Status.SUCCEEDED
                        || value.status() == NodeActivation.Status.FAILED).count());
            } else {
                WorkflowCheckpoint before = codec.decode(Files.readString(output.resolve("before-checkpoint.json"), StandardCharsets.UTF_8));
                WorkflowRunSnapshot restored = runs.get(before.runId());
                require(restored.runId().equals(before.runId()), "Run identity changed");
                require(restored.definitionHash().equals(before.definitionHash()), "Definition hash changed");
                require(restored.executions().subList(0, 5).stream().map(NodeActivation::executionId).toList().equals(
                        before.context().executions().stream().map(WorkflowCheckpoint.Activation::executionId).toList()), "Committed execution identity changed");
                if (arguments[0].equals("restore")) {
                    require(restored.status() == WorkflowGraphRun.Status.PAUSED && restored.revision() == before.revision(), "Restart did not retain PAUSED");
                    require(restored.currentToken().equals(before.currentToken()), "Ready control position changed");
                    write(output.resolve("restored-before-resume.json"), restored);
                    runs.resume(before.runId());
                    await(runs, before.runId(), WorkflowGraphRun.Status.PAUSED);
                    require(harness.requests.size() == 1, "A committed model invocation was repeated");
                    require(harness.requests.getFirst().getHistory().equals(before.context().histories().get("spark-llm::generate")),
                            "The next model request lost its accepted history");
                    runs.resume(before.runId());
                    restored = await(runs, before.runId(), WorkflowGraphRun.Status.SUCCEEDED);
                    write(output.resolve("resumed-model-requests.json"), harness.requests);
                } else {
                    require(arguments[0].equals("query"), "Unknown verification phase");
                    require(restored.status() == WorkflowGraphRun.Status.SUCCEEDED, "Terminal result did not survive another restart");
                    require(harness.requests.isEmpty(), "A query dispatched a model invocation");
                }
                require(restored.executions().size() == 8, "Unexpected extra activations");
                require(restored.executions().stream().filter(value -> value.nodeId().equals("node-start::s")).count() == 1, "START was repeated");
                require("Result: PASS".equals(restored.outputs().get("content")), "Wrong final output");
                require(restored.executions().get(4).attempts().size() == 1, "Ready execution was recreated or retried");
                require(store.get(before.runId()).deadline() == before.deadline(), "Wall clock budget changed across processes");
                Files.writeString(output.resolve(arguments[0] + "-checkpoint.json"), codec.encode(store.get(before.runId())), StandardCharsets.UTF_8);
                write(output.resolve(arguments[0] + "-run.json"), restored);
                result.put("runId", restored.runId());
                result.put("status", restored.status());
                result.put("revision", restored.revision());
                result.put("modelCallsInThisProcess", harness.modelCalls.get());
                result.put("executionIds", restored.executions().stream().map(NodeActivation::executionId).toList());
                result.put("output", restored.outputs().get("content"));
            }
            result.put("verified", true);
            write(output.resolve(arguments[0] + "-result.json"), result);
        } finally {
            streams.destroy();
        }
    }

    private static WorkflowRunSnapshot await(WorkflowRunService runs, String id, WorkflowGraphRun.Status status) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            WorkflowRunSnapshot value = runs.get(id);
            if (value.status() == status) {
                return value;
            }
            require(!value.status().terminal(), "Run ended unexpectedly: " + value.status() + " " + value.error());
            Thread.sleep(5);
        }
        throw new IllegalStateException("Run did not reach " + status);
    }

    private static String required(String name) {
        String value = System.getenv(name);
        require(value != null && !value.isBlank(), "Missing " + name);
        return value;
    }

    private static void write(Path path, Object value) throws Exception {
        Files.writeString(path, MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(value), StandardCharsets.UTF_8);
    }

    private static void require(boolean valid, String message) {
        if (!valid) {
            throw new IllegalStateException(message);
        }
    }
}
