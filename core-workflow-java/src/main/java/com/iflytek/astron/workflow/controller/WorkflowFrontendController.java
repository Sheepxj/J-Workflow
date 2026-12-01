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
 * Frontend-compatible workflow execution controller
 * Provides API compatible with console-hub's workflow chat endpoint
 * 
 * @author 二哥编程星球&Java进阶之路（沉默王二&一灰）
 * @version 1.0.0
 */
@Slf4j
@RestController
@RequestMapping("/api/v1/workflow")
public class WorkflowFrontendController {

    private final WorkflowChatGateway chat;

    public WorkflowFrontendController(WorkflowChatGateway chat) {
        this.chat = chat;
    }

    /**
     * Frontend-compatible workflow chat stream endpoint
     * Endpoint: POST /api/v1/workflow/chat/stream
     * <p>
     * Request body:
     * {
     * "flowId": "184736",
     * "inputs": { "user_input": "介绍一下 Java" },
     * "chatId": "some-chat-id",
     * "userId": "user-id"
     * }
     */
    @PostMapping(value = "/chat/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter workflowChatStream(@RequestBody FrontendWorkflowRequest request,
                                         @RequestHeader(name = WorkflowChatGateway.ENGINE_HEADER, required = false) String engine,
                                         HttpServletResponse response) {
        log.info("Frontend workflow chat stream request: flowId={}, userId={}, chatId={}",
                request.getFlowId(), request.getUserId(), request.getChatId());

        return chat.stream(request.getFlowId(), request.getChatId(), request.getInputs(), engine, response, true);
    }

    /**
     * Frontend workflow request (compatible with console-hub format)
     */
    @Data
    public static class FrontendWorkflowRequest {

        @JsonProperty("flow_id")
        private String flowId;

        @JsonProperty("parameters")
        private Map<String, Object> inputs;

        @JsonProperty("chatId")
        private String chatId;

        @JsonProperty("uid")
        private String userId;

        @JsonProperty("regen")
        private Boolean regen;
    }
}
