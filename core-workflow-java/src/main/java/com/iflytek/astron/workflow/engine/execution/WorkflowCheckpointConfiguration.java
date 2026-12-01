package com.iflytek.astron.workflow.engine.execution;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;

@Configuration(proxyBeanMethods = false)
public class WorkflowCheckpointConfiguration {
    @Bean
    public WorkflowCheckpointStore workflowCheckpointStore(ObjectMapper mapper,
            @Qualifier("workflowDataSource") ObjectProvider<DataSource> sources,
            @Value("${workflow.control-flow.store:memory}") String store,
            @Value("${workflow.control-flow.initialize-schema:false}") boolean initializeSchema) {
        return switch (store) {
            case "memory" -> new InMemoryWorkflowCheckpointStore();
            case "jdbc" -> new JdbcWorkflowCheckpointStore(sources.getObject(), new WorkflowCheckpointCodec(mapper), initializeSchema);
            default -> throw new IllegalArgumentException("Unknown workflow.control-flow.store: " + store);
        };
    }
}
