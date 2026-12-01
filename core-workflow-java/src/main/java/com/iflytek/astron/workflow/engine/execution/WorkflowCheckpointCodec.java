package com.iflytek.astron.workflow.engine.execution;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONWriter;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.exception.ErrorCode;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;

public final class WorkflowCheckpointCodec {
    private final ObjectMapper mapper;

    public WorkflowCheckpointCodec() {
        this(new ObjectMapper());
    }

    public WorkflowCheckpointCodec(ObjectMapper mapper) {
        this.mapper = mapper.copy().setSerializationInclusion(JsonInclude.Include.ALWAYS)
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    public String encode(WorkflowCheckpoint checkpoint) {
        validate(checkpoint);
        try {
            return mapper.writeValueAsString(checkpoint);
        } catch (JsonProcessingException invalid) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_INVALID, "Cannot encode workflow checkpoint", invalid);
        }
    }

    public WorkflowCheckpoint decode(String json) {
        try {
            WorkflowCheckpoint checkpoint = mapper.readValue(json, WorkflowCheckpoint.class);
            validate(checkpoint);
            return checkpoint;
        } catch (JsonProcessingException | IllegalArgumentException invalid) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_INVALID, "Cannot decode workflow checkpoint", invalid);
        }
    }

    public static String definitionJson(WorkflowDSL definition) {
        Map<String, Object> value = new LinkedHashMap<>();
        value.put("flowId", definition.getFlowId());
        value.put("uuid", definition.getUuid());
        value.put("nodes", definition.getNodes().stream().map(node -> Map.of("id", node.getId(), "data", node.getData())).toList());
        value.put("edges", definition.getEdges().stream().map(edge -> {
            Map<String, Object> fields = new LinkedHashMap<>();
            fields.put("sourceNodeId", edge.getSource());
            fields.put("targetNodeId", edge.getTarget());
            fields.put("sourceHandle", edge.getSourceHandle());
            return fields;
        }).toList());
        return JSON.toJSONString(value, JSONWriter.Feature.WriteNulls);
    }

    public static String hash(String definitionJson) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(definitionJson.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException(unavailable);
        }
    }

    public static void validate(WorkflowCheckpoint checkpoint) {
        if (checkpoint == null || checkpoint.formatVersion() < 1 || checkpoint.formatVersion() > WorkflowCheckpoint.FORMAT_VERSION
                || !WorkflowCheckpoint.IMPLEMENTATION.equals(checkpoint.implementation())
                || checkpoint.definitionJson() == null || !hash(checkpoint.definitionJson()).equals(checkpoint.definitionHash())
                || checkpoint.runId() == null || checkpoint.runId().isBlank() || checkpoint.revision() < 0
                || checkpoint.status() == null || checkpoint.context() == null || checkpoint.limits() == null
                || checkpoint.pending() == null || checkpoint.issued() == null || checkpoint.consumed() == null
                || checkpoint.scheduler() == null || checkpoint.breakpoints() == null || checkpoint.passedBreakpoints() == null
                || checkpoint.formatVersion() >= 3 && checkpoint.parallel() == null
                || checkpoint.formatVersion() < 3 && checkpoint.parallel() != null && checkpoint.parallel().enabled()) {
            throw new WorkflowCheckpointException(ErrorCode.WORKFLOW_CHECKPOINT_INVALID, "Unsupported or inconsistent workflow checkpoint");
        }
    }
}
