package com.iflytek.astron.workflow.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.iflytek.astron.workflow.engine.execution.InMemoryWorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.JdbcWorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.NodeActivation;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpoint;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointCodec;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointConfiguration;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointException;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointStore;
import com.iflytek.astron.workflow.engine.execution.WorkflowExecutionLimits;
import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun;
import com.iflytek.astron.workflow.engine.integration.model.LlmChatHistory;
import com.iflytek.astron.workflow.exception.ErrorCode;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.AbstractDataSource;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkflowCheckpointTransactionTest {
    @ParameterizedTest
    @CsvSource({"sequential,mock::work", "branch-cycle,spark-llm::generate"})
    void aFailureAfterTheSqlUpdateRollsBackResultsVariablesRoutesEventsAndHistory(String fixture, String target) throws Exception {
        JdbcDataSource actual = WorkflowCheckpointRecoveryTest.source();
        FailingDataSource source = new FailingDataSource(actual, target);
        WorkflowCheckpointStore store = new JdbcWorkflowCheckpointStore(source, new WorkflowCheckpointCodec(), true);
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = harness.executor.start(harness.executor.prepare(harness.fixture(fixture)), Map.of("text", "seed"), harness.callback,
                    new WorkflowExecutionLimits(10, 100, 120000), Set.of(), store);
            assertTrue(harness.executor.tick(run));
            long startSequence = run.snapshot().lastEventSequence();
            WorkflowCheckpointException failure = assertThrows(WorkflowCheckpointException.class, () -> harness.executor.tick(run));
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_STORAGE_ERROR, failure.getCode());
            assertTrue(source.injected.get());
            WorkflowCheckpoint durable = store.get(run.getContext().getRunId());
            assertEquals(WorkflowGraphRun.Status.RUNNING, durable.status());
            assertEquals(2, durable.context().executions().size());
            WorkflowCheckpoint.Activation execution = durable.context().executions().getLast();
            assertEquals(target, execution.nodeId());
            assertEquals(NodeActivation.Status.RUNNING, execution.status());
            assertNull(execution.result());
            assertEquals(NodeActivation.AttemptStatus.SUCCEEDED, execution.attempts().getLast().status());
            assertFalse(durable.context().variables().containsKey(target));
            assertFalse(run.getContext().variables().containsKey(target));
            assertTrue(durable.outputs().isEmpty());
            assertTrue(durable.pending().isEmpty());
            assertEquals(target, durable.currentToken().targetNodeId());
            assertEquals(durable.currentToken(), run.snapshot().currentToken());
            assertEquals(durable.consumed(), run.consumedTokenIds());
            assertEquals(durable.context().activationCounts().get(target), run.getContext().activationCount(target));
            assertEquals(durable.context().events(), run.getContext().events(0, 1000));
            assertEquals(WorkflowGraphRun.Status.FAILED, run.status());
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_STORAGE_ERROR.getCode(), run.errorCode());
            assertFalse(harness.executor.tick(run));
            assertTrue(durable.context().events().size() > startSequence);
            assertEquals(0, run.getContext().activationCount("node-end::e"));
            harness.callback.finished();
            assertFalse(harness.frames.stream().anyMatch(frame -> target.equals(frame.getWorkflowStep().getNode().getId())
                    && "stop".equals(frame.getWorkflowStep().getNode().getFinishReason())));
            if (target.startsWith("spark-llm")) {
                assertTrue(run.getContext().histories().getOrDefault(target, List.of()).isEmpty());
                assertTrue(LlmChatHistory.getHistory(run.getContext().getChatId(), target).isEmpty());
            }
        }
    }

    @Test
    void preparationFailureRollsBackTheNewActivationItsCountAndTokenConsumption() throws Exception {
        WorkflowCheckpointStore delegate = new InMemoryWorkflowCheckpointStore();
        WorkflowCheckpointStore failing = new WorkflowCheckpointStore() {
            @Override
            public void create(WorkflowCheckpoint value) {
                delegate.create(value);
            }

            @Override
            public WorkflowCheckpoint get(String id) {
                return delegate.get(id);
            }

            @Override
            public void update(WorkflowCheckpoint value, long revision) {
                if (value.context().executions().stream().anyMatch(execution -> execution.nodeId().equals("mock::work"))) {
                    throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_STORAGE_ERROR, "injected ready write failure");
                }
                delegate.update(value, revision);
            }

            @Override
            public Set<String> pausedRunIds() {
                return delegate.pausedRunIds();
            }
        };
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = harness.executor.start(harness.executor.prepare(harness.fixture("sequential")), Map.of("text", "seed"), harness.callback,
                    new WorkflowExecutionLimits(10, 30, 120000), Set.of(), failing);
            harness.executor.tick(run);
            WorkflowCheckpoint before = delegate.get(run.getContext().getRunId());
            assertThrows(WorkflowCheckpointException.class, () -> harness.executor.tick(run));
            assertEquals(before, delegate.get(before.runId()));
            assertEquals(1, run.getContext().activationCount());
            assertEquals(0, run.getContext().activationCount("mock::work"));
            assertEquals(before.pending(), run.pending());
            assertEquals(before.consumed(), run.consumedTokenIds());
            assertEquals(before.context().events(), run.getContext().events(0, 1000));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void storesReturnDetachedSnapshotsAndRejectStaleRevisions(boolean jdbc) throws Exception {
        WorkflowCheckpointStore store = jdbc ? new JdbcWorkflowCheckpointStore(WorkflowCheckpointRecoveryTest.source(), new WorkflowCheckpointCodec(), true)
                : new InMemoryWorkflowCheckpointStore();
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = harness.executor.start(harness.executor.prepare(harness.fixture("sequential")), Map.of("text", "seed"), harness.callback,
                    new WorkflowExecutionLimits(10, 30, 120000), Set.of(), store);
            run.pause();
            WorkflowCheckpoint saved = store.get(run.getContext().getRunId());
            assertTrue(store.pausedRunIds().contains(saved.runId()));
            saved.context().variables().get("node-start::s").put("text", "edited read copy");
            assertEquals("seed", store.get(saved.runId()).context().variables().get("node-start::s").get("text"));
            WorkflowCheckpoint original = store.get(saved.runId());
            long now = System.currentTimeMillis();
            var owned = store.acquire(original.runId(), "transaction-test", now, 15000);
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT,
                    assertThrows(WorkflowCheckpointException.class, () -> store.update(original.withRevision(original.revision() + 1), original.revision())).getCode());
            store.updateOwned(original.withRevision(original.revision() + 1), original.revision(), owned.lease(), now);
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_CONFLICT,
                    assertThrows(WorkflowCheckpointException.class, () -> store.updateOwned(original.withRevision(original.revision() + 1), original.revision(), owned.lease(), now)).getCode());
            store.release(original.runId(), owned.lease());
        }
    }

    @ParameterizedTest
    @CsvSource({"status,FAILED", "definition_hash,corrupted", "snapshot_version,999"})
    void inconsistentDatabaseHeadersCannotBeRestored(String column, String value) throws Exception {
        JdbcDataSource source = WorkflowCheckpointRecoveryTest.source();
        WorkflowCheckpointStore store = new JdbcWorkflowCheckpointStore(source, new WorkflowCheckpointCodec(), true);
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport()) {
            WorkflowGraphRun run = harness.executor.start(harness.executor.prepare(harness.fixture("sequential")), Map.of(), harness.callback,
                    new WorkflowExecutionLimits(10, 30, 120000), Set.of(), store);
            run.pause();
            new JdbcTemplate(source).update("UPDATE workflow_graph_run SET " + column + "=? WHERE run_id=?", value, run.getContext().getRunId());
            assertEquals(ErrorCode.WORKFLOW_CHECKPOINT_INVALID,
                    assertThrows(WorkflowCheckpointException.class, () -> store.get(run.getContext().getRunId())).getCode());
        }
    }

    @Test
    void jdbcConfigurationBindsOnlyToTheJavaWorkflowDataSource() throws Exception {
        JdbcDataSource workflow = WorkflowCheckpointRecoveryTest.source();
        JdbcDataSource link = WorkflowCheckpointRecoveryTest.source();
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("p4", Map.of(
                    "workflow.control-flow.store", "jdbc", "workflow.control-flow.initialize-schema", "true")));
            context.registerBean(ObjectMapper.class);
            context.registerBean("workflowDataSource", DataSource.class, () -> workflow);
            context.registerBean("linkDataSource", DataSource.class, () -> link);
            context.register(WorkflowCheckpointConfiguration.class);
            context.refresh();
            assertTrue(context.getBean(WorkflowCheckpointStore.class) instanceof JdbcWorkflowCheckpointStore);
            assertEquals(1, new JdbcTemplate(workflow).queryForObject("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME='WORKFLOW_GRAPH_RUN'", Integer.class));
            assertEquals(0, new JdbcTemplate(link).queryForObject("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME='WORKFLOW_GRAPH_RUN'", Integer.class));
        }
    }

    @Test
    void aConcurrentReaderCannotObserveAnUncommittedSuccessWhenTheFinalWriteFails() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        WorkflowCheckpointStore delegate = new InMemoryWorkflowCheckpointStore();
        WorkflowCheckpointStore failing = new WorkflowCheckpointStore() {
            @Override
            public void create(WorkflowCheckpoint value) {
                delegate.create(value);
            }

            @Override
            public WorkflowCheckpoint get(String id) {
                return delegate.get(id);
            }

            @Override
            public void update(WorkflowCheckpoint value, long revision) {
                if (value.status() == WorkflowGraphRun.Status.SUCCEEDED) {
                    entered.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                    throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_STORAGE_ERROR, "injected terminal write failure");
                }
                delegate.update(value, revision);
            }

            @Override
            public Set<String> pausedRunIds() {
                return delegate.pausedRunIds();
            }
        };
        try (WorkflowGraphTestSupport harness = new WorkflowGraphTestSupport(); ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            WorkflowGraphRun run = harness.executor.start(harness.executor.prepare(harness.fixture("sequential")), Map.of("text", "seed"), harness.callback,
                    new WorkflowExecutionLimits(10, 30, 120000), Set.of(), failing);
            Future<?> driving = callers.submit(() -> harness.executor.runToCompletion(run));
            try {
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                Future<WorkflowGraphRun.Status> reading = callers.submit(run::status);
                assertThrows(TimeoutException.class, () -> reading.get(100, TimeUnit.MILLISECONDS));
                release.countDown();
                assertThrows(Exception.class, () -> driving.get(2, TimeUnit.SECONDS));
                assertEquals(WorkflowGraphRun.Status.FAILED, reading.get(2, TimeUnit.SECONDS));
                assertEquals(WorkflowGraphRun.Status.RUNNING, delegate.get(run.getContext().getRunId()).status());
            } finally {
                release.countDown();
            }
        }
    }

    private static final class FailingDataSource extends AbstractDataSource {
        private final DataSource delegate;
        private final String target;
        private final AtomicBoolean injected = new AtomicBoolean();
        private final ObjectMapper mapper = new ObjectMapper();

        private FailingDataSource(DataSource delegate, String target) {
            this.delegate = delegate;
            this.target = target;
        }

        @Override
        public Connection getConnection() throws SQLException {
            return wrap(delegate.getConnection());
        }

        @Override
        public Connection getConnection(String user, String password) throws SQLException {
            return wrap(delegate.getConnection(user, password));
        }

        private Connection wrap(Connection connection) {
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class}, (proxy, method, arguments) -> {
                Object returned = invoke(connection, method, arguments);
                if (method.getName().equals("prepareStatement") && arguments[0].toString().startsWith("UPDATE workflow_graph_run")) {
                    return wrap((PreparedStatement) returned);
                }
                return returned;
            });
        }

        private PreparedStatement wrap(PreparedStatement statement) {
            Map<Integer, Object> parameters = new HashMap<>();
            return (PreparedStatement) Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(), new Class<?>[]{PreparedStatement.class}, (proxy, method, arguments) -> {
                if (method.getName().startsWith("set") && arguments != null && arguments.length >= 2 && arguments[0] instanceof Integer index) {
                    parameters.put(index, arguments[1]);
                }
                Object returned = invoke(statement, method, arguments);
                if (method.getName().equals("executeUpdate") && parameters.get(5) instanceof String json) {
                    JsonNode saved = mapper.readTree(json);
                    for (JsonNode execution : saved.path("context").path("executions")) {
                        if (execution.path("nodeId").asText().equals(target) && !execution.path("result").isNull()
                                && injected.compareAndSet(false, true)) {
                            throw new SQLException("injected after UPDATE and before COMMIT", "40001");
                        }
                    }
                }
                return returned;
            });
        }

        private Object invoke(Object target, Method method, Object[] arguments) throws Throwable {
            try {
                return method.invoke(target, arguments);
            } catch (InvocationTargetException failure) {
                throw failure.getCause();
            }
        }
    }
}
