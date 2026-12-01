package com.iflytek.astron.workflow.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.iflytek.astron.workflow.engine.execution.JdbcWorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.NodeActivation;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpoint;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointCodec;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunEvent;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunService;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunSnapshot;
import com.iflytek.astron.workflow.engine.metrics.WorkflowMetrics;
import com.iflytek.astron.workflow.engine.node.impl.mock.MockNodeExecutor;
import com.iflytek.astron.workflow.engine.domain.NodeRunResult;
import com.iflytek.astron.workflow.engine.domain.NodeState;
import com.iflytek.astron.workflow.engine.util.WorkflowStreamVirtualThreadExecutor;
import com.iflytek.astron.workflow.flow.service.WorkflowService;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.LEFT;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.LIMITS;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.MERGE;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.RIGHT;
import static com.iflytek.astron.workflow.engine.WorkflowParallelGraphTest.TAIL;
import static org.mockito.Mockito.mock;

public final class WorkflowParallelProcessProbe {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private WorkflowParallelProcessProbe() {
    }

    public static void main(String[] arguments) throws Exception {
        String phase = arguments[0];
        Path output = Path.of(arguments[1]).toAbsolutePath().normalize();
        Path snapshotFile = output.resolve("before-checkpoint.json");
        DriverManagerDataSource source = new DriverManagerDataSource();
        source.setDriverClassName("com.mysql.cj.jdbc.Driver");
        source.setUrl(required("P4_JDBC_URL"));
        source.setUsername(required("P4_JDBC_USERNAME"));
        source.setPassword(System.getenv().getOrDefault("P4_JDBC_PASSWORD", ""));
        JdbcTemplate jdbc = new JdbcTemplate(source);
        WorkflowCheckpointCodec codec = new WorkflowCheckpointCodec();
        JdbcWorkflowCheckpointStore store = new JdbcWorkflowCheckpointStore(source, codec, true);
        WorkflowCheckpoint before = phase.equals("create") ? null : codec.decode(Files.readString(snapshotFile));
        if (phase.equals("cleanup")) {
            int deleted = jdbc.update("DELETE FROM workflow_graph_run WHERE run_id=?", before.runId());
            write(output.resolve("cleanup.json"), Map.of("runId", before.runId(), "deleted", deleted,
                    "leaseRowsRemaining", jdbc.queryForObject("SELECT COUNT(*) FROM workflow_graph_lease WHERE run_id=?", Integer.class, before.runId())));
            return;
        }
        List<String> calls = new CopyOnWriteArrayList<>();
        var tracking = new MockNodeExecutor() {
            @Override
            protected NodeRunResult executeNode(NodeState state, Map<String, Object> inputs) {
                calls.add(state.node().getId());
                return super.executeNode(state, inputs);
            }
        };
        var streams = new WorkflowStreamVirtualThreadExecutor(mock(WorkflowMetrics.class));
        try (var harness = new WorkflowGraphTestSupport(tracking);
             var runs = new WorkflowRunService(harness.executor, mock(WorkflowService.class), streams,
                     Executors.newVirtualThreadPerTaskExecutor(), store)) {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("pid", ProcessHandle.current().pid());
            result.put("mysqlVersion", jdbc.queryForObject("SELECT VERSION()", String.class));
            WorkflowRunSnapshot snapshot;
            if (phase.equals("create")) {
                String id = runs.start(WorkflowParallelGraphTest.withTail(false), Map.of("text", "seed"),
                        LIMITS, Set.of(TAIL), (type, data) -> { }, null, true);
                snapshot = await(runs, id, WorkflowGraphRun.Status.PAUSED);
                var batch = snapshot.parallel().batch();
                require(batch != null && batch.branches().getFirst().arrived()
                        && !batch.branches().getLast().arrived(), "Expected one arrival and one remaining branch");
                require(batch.branches().getLast().token().targetNodeId().equals(TAIL), "Remaining branch position differs");
                require(calls.size() == 2 && calls.containsAll(List.of(LEFT, RIGHT)), "Unexpected calls before pause");
                require(snapshot.executions().stream().noneMatch(item -> item.nodeId().equals(MERGE)), "Join started before all arrivals");
                Files.writeString(snapshotFile, codec.encode(store.get(id)), StandardCharsets.UTF_8);
                result.put("batchId", batch.id());
                result.put("arrivedBefore", batch.branches().stream().filter(branch -> branch.arrived()).count());
                result.put("remainingBefore", batch.branches().stream().filter(branch -> !branch.arrived()).count());
                result.put("completedActivations", snapshot.executions().stream().filter(item -> item.status() == NodeActivation.Status.SUCCEEDED).count());
            } else {
                snapshot = runs.get(before.runId());
                if (phase.equals("restore")) {
                    require(snapshot.status() == WorkflowGraphRun.Status.PAUSED && snapshot.parallel().equals(before.parallel()), "Batch state changed across JVMs");
                    require(calls.isEmpty(), "Reading a paused run made a business call");
                    write(output.resolve("restored-before-resume.json"), snapshot);
                    runs.resume(before.runId());
                    snapshot = await(runs, before.runId(), WorkflowGraphRun.Status.SUCCEEDED);
                    require(calls.equals(List.of(TAIL, MERGE)), "Committed sibling calls were repeated or join ran early");
                } else {
                    require(phase.equals("query") && snapshot.status() == WorkflowGraphRun.Status.SUCCEEDED && calls.isEmpty(),
                            "Checking terminal state executed work");
                }
                var ids = before.context().executions().stream().map(WorkflowCheckpoint.Activation::executionId).toList();
                require(snapshot.executions().subList(0, ids.size()).stream().map(NodeActivation::executionId).toList().equals(ids), "Activation identities changed");
                require(snapshot.executions().size() == 6 && snapshot.parallel().batch() == null, "Unexpected activation count or unclosed batch");
                var tail = snapshot.executions().stream().filter(item -> item.nodeId().equals(TAIL)).findFirst().orElseThrow();
                var right = snapshot.executions().stream().filter(item -> item.nodeId().equals(RIGHT)).findFirst().orElseThrow();
                require(right.executionId().equals(tail.inputOrigins().get("input").executionId()), "Branch input lost its producer");
                var join = snapshot.executions().stream().filter(item -> item.nodeId().equals(MERGE)).findFirst().orElseThrow();
                require(snapshot.arrivals().get(join.activationId()).size() == 2 && join.attempts().size() == 1, "Join was not executed once with two arrivals");
                var event = runs.events(before.runId(), 0, 1000).stream().filter(item -> item.type() == WorkflowRunEvent.Type.PARALLEL_JOINED).findFirst().orElseThrow();
                require(before.parallel().batch().id().equals(event.data().get("batchId")), "Joined a different batch");
                require("Result: seed".equals(snapshot.outputs().get("content")), "Final output changed");
                result.put("joinAttempts", join.attempts().size());
                result.put("output", snapshot.outputs().get("content"));
            }
            result.put("runId", snapshot.runId());
            result.put("status", snapshot.status());
            result.put("revision", snapshot.revision());
            result.put("executionIds", snapshot.executions().stream().map(NodeActivation::executionId).toList());
            result.put("calls", calls);
            result.put("verified", true);
            write(output.resolve(phase + "-run.json"), snapshot);
            write(output.resolve(phase + "-database.json"), jdbc.queryForList(
                    "SELECT run_id,status,revision,snapshot_version FROM workflow_graph_run WHERE run_id=?", snapshot.runId()));
            write(output.resolve(phase + "-result.json"), result);
        } finally {
            streams.destroy();
        }
    }

    private static WorkflowRunSnapshot await(WorkflowRunService runs, String id, WorkflowGraphRun.Status expected) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < until) {
            var snapshot = runs.get(id);
            if (snapshot.status() == expected) {
                return snapshot;
            }
            require(!snapshot.status().terminal(), "Unexpected terminal state " + snapshot.status() + ": " + snapshot.error());
            TimeUnit.MILLISECONDS.sleep(20);
        }
        throw new IllegalStateException("Timed out waiting for " + expected);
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
