package com.iflytek.astron.workflow.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.iflytek.astron.workflow.engine.execution.JdbcWorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.NodeActivation;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpoint;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointCodec;
import com.iflytek.astron.workflow.engine.execution.WorkflowExecutionLimits;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphExecutor;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowRecovery;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunService;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunSnapshot;
import com.iflytek.astron.workflow.engine.metrics.WorkflowMetrics;
import com.iflytek.astron.workflow.engine.util.WorkflowStreamVirtualThreadExecutor;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import com.iflytek.astron.workflow.flow.service.WorkflowService;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.mockito.Mockito.mock;

public final class WorkflowActiveRecoveryProcessProbe {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private WorkflowActiveRecoveryProcessProbe() {
    }

    public static void main(String[] arguments) throws Exception {
        String phase = arguments[0];
        Path output = Path.of(arguments[1]).toAbsolutePath().normalize();
        boolean safe = arguments[2].equals("safe");
        DriverManagerDataSource source = new DriverManagerDataSource();
        source.setDriverClassName("com.mysql.cj.jdbc.Driver");
        source.setUrl(required("P5_JDBC_URL"));
        source.setUsername(required("P5_JDBC_USERNAME"));
        source.setPassword(System.getenv().getOrDefault("P5_JDBC_PASSWORD", ""));
        WorkflowCheckpointCodec codec = new WorkflowCheckpointCodec();
        JdbcWorkflowCheckpointStore store = new JdbcWorkflowCheckpointStore(source, codec, true);
        JdbcTemplate jdbc = new JdbcTemplate(source);
        WorkflowCheckpoint before = Files.exists(output.resolve("before-checkpoint.json"))
                ? codec.decode(Files.readString(output.resolve("before-checkpoint.json"), StandardCharsets.UTF_8)) : null;
        if (phase.equals("cleanup")) {
            String cleanupId = before == null ? MAPPER.readTree(output.resolve("run-created.json").toFile()).path("runId").asText() : before.runId();
            require(!cleanupId.isBlank(), "Missing run identity for cleanup");
            int deleted = jdbc.update("DELETE FROM workflow_graph_run WHERE run_id=?", cleanupId);
            write(output.resolve("cleanup.json"), Map.of("runId", cleanupId, "deleted", deleted,
                    "leaseRowsRemaining", jdbc.queryForObject("SELECT COUNT(*) FROM workflow_graph_lease WHERE run_id=?", Integer.class, cleanupId)));
            return;
        }
        String endpoint = MAPPER.readTree(output.resolve("tool-ready.json").toFile()).path("endpoint").asText();
        WorkflowStreamVirtualThreadExecutor streams = new WorkflowStreamVirtualThreadExecutor(mock(WorkflowMetrics.class));
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport(WorkflowRecoveryPluginFixture.executor(endpoint));
             WorkflowGraphExecutor executor = new WorkflowGraphExecutor(harness.bridge, new WorkflowExecutionLimits(20, 100, 300000),
                     Clock.systemUTC(), Executors.newVirtualThreadPerTaskExecutor(), 1500);
             WorkflowRunService runs = new WorkflowRunService(executor, mock(WorkflowService.class), streams,
                     Executors.newVirtualThreadPerTaskExecutor(), store)) {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("pid", ProcessHandle.current().pid());
            result.put("mysqlVersion", jdbc.queryForObject("SELECT VERSION()", String.class));
            if (phase.equals("crash")) {
                String id = runs.start(WorkflowRecoveryPluginFixture.definition(safe), Map.of("text", "seed"),
                        new WorkflowExecutionLimits(20, 100, 300000), Set.of(), (type, data) -> { },
                        new WorkflowRecovery.Options(safe ? Set.of("plugin::tool") : Set.of()));
                write(output.resolve("run-created.json"), Map.of("runId", id));
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
                while (!Files.exists(output.resolve("effect-applied.json")) && System.nanoTime() < until) {
                    TimeUnit.MILLISECONDS.sleep(25);
                }
                require(Files.exists(output.resolve("effect-applied.json")), "Tool did not apply the business effect");
                WorkflowCheckpoint saved = store.get(id);
                require(saved.status() == WorkflowGraphRun.Status.RUNNING, "Expected an active durable run");
                WorkflowCheckpoint.Activation active = saved.context().executions().getLast();
                require(active.status() == NodeActivation.Status.RUNNING && active.result() == null
                        && active.attempts().getLast().status() == NodeActivation.AttemptStatus.RUNNING, "Call was already committed");
                Files.writeString(output.resolve("before-checkpoint.json"), codec.encode(saved), StandardCharsets.UTF_8);
                write(output.resolve("before-database.json"), jdbc.queryForList("SELECT r.run_id,r.status,r.revision,l.owner_id,l.epoch,l.expires_at "
                        + "FROM workflow_graph_run r JOIN workflow_graph_lease l ON r.run_id=l.run_id WHERE r.run_id=?", id));
                result.put("runId", id);
                result.put("executionId", active.executionId());
                result.put("attemptId", active.attempts().getLast().attemptId());
                result.put("status", saved.status());
                result.put("effectCount", 1);
                result.put("verified", true);
                write(output.resolve("crash-ready.json"), result);
                new CountDownLatch(1).await();
                throw new IllegalStateException("Crash probe must be terminated externally");
            }
            require(before != null, "Missing pre-crash snapshot");
            String id = before.runId();
            WorkflowCheckpoint.Activation interrupted = before.context().executions().getLast();
            if (phase.equals("restore")) {
                if (!safe) {
                    WorkflowRunSnapshot unknown = await(runs, id, WorkflowGraphRun.Status.RECOVERY_REQUIRED);
                    write(output.resolve("recovery-required.json"), unknown);
                    require(tool(output).path("requestCount").asInt() == 1, "Manual policy replayed an unknown call");
                    require(unknown.executions().getLast().executionId().equals(interrupted.executionId()), "Interrupted identity changed");
                    boolean refused = false;
                    try {
                        runs.resume(id);
                    } catch (NodeCustomException expected) {
                        refused = expected.getCode() == 1115;
                    }
                    require(refused, "Unresolved run resumed");
                    String incidentId = unknown.recovery().incidents().getFirst().incidentId();
                    runs.resolve(id, interrupted.executionId(), new WorkflowRecovery.Request(incidentId, WorkflowRecovery.Action.COMPLETE,
                            Map.of("output", "RETRY"), "RETRY", null, 0));
                    WorkflowRunSnapshot paused = runs.get(id);
                    require(paused.status() == WorkflowGraphRun.Status.PAUSED && paused.pending().size() == 1, "Manual COMPLETE did not retain successors and pause");
                    write(output.resolve("confirmed-paused.json"), paused);
                    runs.resume(id);
                }
                await(runs, id, WorkflowGraphRun.Status.SUCCEEDED);
            } else {
                require(phase.equals("query"), "Unknown process phase");
                require(runs.get(id).status() == WorkflowGraphRun.Status.SUCCEEDED, "Terminal run was revived");
            }
            WorkflowRunSnapshot done = runs.get(id);
            JsonNode tool = tool(output);
            List<NodeActivation> plugins = done.executions().stream().filter(execution -> execution.nodeId().equals("plugin::tool")).toList();
            require(plugins.getFirst().executionId().equals(interrupted.executionId()), "Recovery created another activation");
            require(done.executions().stream().filter(execution -> execution.nodeId().equals("node-start::s")).count() == 1, "START was repeated");
            require(done.deadline() == before.deadline(), "Recovery reset the wall clock budget");
            require(plugins.getFirst().attempts().getFirst().status() == NodeActivation.AttemptStatus.INTERRUPTED, "Interrupted attempt history was lost");
            require(tool.path("effectCount").asInt() == (safe ? 2 : 1) && tool.path("requestCount").asInt() == (safe ? 3 : 1), "Wrong business effects or wire calls");
            if (safe) {
                require(plugins.size() == 2 && plugins.getFirst().attempts().size() == 2 && plugins.getLast().attempts().size() == 1, "Loop or retry identities differ");
                require(tool.path("calls").get(0).equals(tool.path("calls").get(1)), "Retry key changed");
                require(!tool.path("calls").get(1).equals(tool.path("calls").get(2)), "New activation reused an old key");
                require("Result: PASS".equals(done.outputs().get("content")), "Loop did not exit using original IF_ELSE");
            } else {
                require(plugins.size() == 1 && plugins.getFirst().attempts().size() == 1, "Manual completion invoked the tool");
            }
            write(output.resolve(phase + "-run.json"), done);
            Files.writeString(output.resolve(phase + "-checkpoint.json"), codec.encode(store.get(id)), StandardCharsets.UTF_8);
            write(output.resolve(phase + "-database.json"), jdbc.queryForList("SELECT run_id,status,revision,snapshot_version FROM workflow_graph_run WHERE run_id=?", id));
            result.put("runId", id);
            result.put("executionId", plugins.getFirst().executionId());
            result.put("pluginExecutionIds", plugins.stream().map(NodeActivation::executionId).toList());
            result.put("status", done.status());
            result.put("effectCount", tool.path("effectCount").asInt());
            result.put("requestCount", tool.path("requestCount").asInt());
            result.put("keys", MAPPER.convertValue(tool.path("calls"), List.class));
            result.put("verified", true);
            write(output.resolve(phase + "-result.json"), result);
        } finally {
            streams.destroy();
        }
    }

    private static WorkflowRunSnapshot await(WorkflowRunService runs, String id, WorkflowGraphRun.Status status) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        while (System.nanoTime() < until) {
            WorkflowRunSnapshot current = runs.get(id);
            if (current.status() == status) {
                return current;
            }
            require(!current.status().terminal(), "Unexpected terminal state: " + current.status() + " " + current.error());
            TimeUnit.MILLISECONDS.sleep(25);
        }
        throw new IllegalStateException("Timed out awaiting " + status);
    }

    private static JsonNode tool(Path output) throws Exception {
        return MAPPER.readTree(output.resolve("tool-state.json").toFile());
    }

    private static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing " + name);
        }
        return value;
    }

    private static void write(Path path, Object value) throws Exception {
        Files.writeString(path, MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(value), StandardCharsets.UTF_8);
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
