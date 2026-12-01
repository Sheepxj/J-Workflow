package com.iflytek.astron.workflow.engine;

import com.alibaba.fastjson2.JSON;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.domain.chain.Node;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointCodec;
import com.iflytek.astron.workflow.engine.integration.plugins.PluginServiceClient;
import com.iflytek.astron.workflow.engine.integration.plugins.aitools.AiToolsIntegration;
import com.iflytek.astron.workflow.engine.node.impl.plugin.PluginNodeExecutor;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Map;
import java.util.UUID;

final class WorkflowRecoveryPluginFixture {
    private WorkflowRecoveryPluginFixture() {
    }

    static PluginNodeExecutor executor(String endpoint) {
        AiToolsIntegration integration = new AiToolsIntegration();
        ReflectionTestUtils.setField(integration, "aitoolsUrl", endpoint);
        PluginServiceClient client = new PluginServiceClient();
        ReflectionTestUtils.setField(client, "aiToolsIntegration", integration);
        PluginNodeExecutor executor = new PluginNodeExecutor();
        ReflectionTestUtils.setField(executor, "pluginServiceClient", client);
        return executor;
    }

    static WorkflowDSL definition(boolean loop) throws Exception {
        WorkflowDSL source = LegacyFixtureSupport.load(loop ? "branch-cycle" : "plugin");
        WorkflowDSL definition = JSON.parseObject(WorkflowCheckpointCodec.definitionJson(source)
                .replace("spark-llm::generate", "plugin::tool").replace("\"spark-llm\"", "\"plugin\"")
                .replace("\"name\":\"answer\"", "\"name\":\"output\""), WorkflowDSL.class);
        definition.setUuid(UUID.randomUUID().toString());
        Node plugin = definition.findNodeById("plugin::tool");
        plugin.getData().setNodeParam(Map.of("pluginId", "p5-tool", "appId", "p5-app", "operationId", "invoke", "version", "V1.0"));
        plugin.getData().setRetryConfig(WorkflowActiveRecoveryTest.retries(1));
        return definition;
    }
}
