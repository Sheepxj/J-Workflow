package com.iflytek.astron.workflow.controller;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.servlet.http.HttpServletResponse;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Map;

/**
 * Workflow execution controller
 * Provides REST API for workflow execution with SSE streaming support
 * 
 * @author 二哥编程星球&Java进阶之路（沉默王二&一灰）
 * @version 1.0.0
 */
@Slf4j
@RestController
@RequestMapping("/api/workflow")
public class WorkflowController {

    private final WorkflowChatGateway chat;

    public WorkflowController(WorkflowChatGateway chat) {
        this.chat = chat;
    }

    /**
     * Execute workflow with SSE streaming
     * <p>
     * Endpoint: POST /api/workflow/chat
     * Request body:
     * {
     * "flow_id": "184736",
     * "inputs": { "user_input": "介绍一下 Java" },
     * "chatId": "some-chat-id",
     * "regen": false
     * }
     * <p>
     * Response: SSE stream with events:
     * - node_start: Node execution started
     * - node_output: Node produced output
     * - node_end: Node execution completed
     * - workflow_complete: Workflow finished
     * - error: Error occurred
     */
    @PostMapping(value = "/chat", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter executeWorkflow(@RequestBody WorkflowRequest request,
                                      @RequestHeader(name = WorkflowChatGateway.ENGINE_HEADER, required = false) String engine,
                                      HttpServletResponse response) {
        log.info("Workflow execution request: flowId={}", request.getFlowId());
        return chat.stream(request.getFlowId(), request.getChatId(), request.getInputs(), engine, response, false);
    }

    /**
     * Workflow execution request
     */
    @Data
    public static class WorkflowRequest {

        @JsonProperty("flow_id")
        private String flowId;

        @JsonProperty("inputs")
        private Map<String, Object> inputs;

        @JsonProperty("chatId")
        private String chatId;

        @JsonProperty("regen")
        private Boolean regen;
    }
}
