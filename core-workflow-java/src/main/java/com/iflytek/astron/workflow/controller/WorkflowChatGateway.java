package com.iflytek.astron.workflow.controller;

import com.iflytek.astron.workflow.engine.VariablePool;
import com.iflytek.astron.workflow.engine.WorkflowEngine;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunService;
import com.iflytek.astron.workflow.engine.node.StreamCallback;
import com.iflytek.astron.workflow.engine.node.callback.SseStreamCallback;
import com.iflytek.astron.workflow.engine.util.SseVirtualThreadExecutor;
import com.iflytek.astron.workflow.engine.util.WorkflowExecutor;
import com.iflytek.astron.workflow.exception.WorkflowOverloadedException;
import com.iflytek.astron.workflow.flow.service.WorkflowService;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
@Component
public class WorkflowChatGateway {
    public static final String ENGINE_HEADER = "X-Workflow-Engine";
    public static final String RUN_ID_HEADER = "X-Workflow-Run-Id";

    private final WorkflowService definitions;
    private final WorkflowEngine legacy;
    private final WorkflowRunService enhanced;
    private final SseVirtualThreadExecutor streams;
    private final WorkflowExecutor requests;
    private final Engine defaultEngine;

    public WorkflowChatGateway(WorkflowService definitions, WorkflowEngine legacy, WorkflowRunService enhanced,
                               SseVirtualThreadExecutor streams, WorkflowExecutor requests,
                               @Value("${workflow.control-flow.chat-engine:legacy}") String defaultEngine) {
        this.definitions = definitions;
        this.legacy = legacy;
        this.enhanced = enhanced;
        this.streams = streams;
        this.requests = requests;
        this.defaultEngine = Engine.parse(defaultEngine);
    }

    public SseEmitter stream(String flowId, String chatId, Map<String, Object> inputs,
                             String override, HttpServletResponse response, boolean frontend) {
        Engine engine = defaultEngine;
        if (override != null) {
            try {
                engine = Engine.parse(override);
            } catch (IllegalArgumentException invalid) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, invalid.getMessage());
            }
        }
        SseEmitter emitter = new SseEmitter(600_000L);
        SseStreamCallback callback = new SseStreamCallback(emitter, streams);
        if (engine == Engine.LEGACY) {
            requests.execute(callback, () -> executeLegacy(flowId, chatId, inputs, callback, frontend));
        } else {
            startEnhanced(flowId, chatId, inputs, response, frontend, emitter, callback);
        }
        return emitter;
    }

    private void executeLegacy(String flowId, String chatId, Map<String, Object> inputs,
                               SseStreamCallback callback, boolean frontend) {
        try {
            WorkflowDSL definition = definitions.getWorkflowDSL(flowId);
            definition.setUuid(chatId);
            legacy.execute(definition, new VariablePool(), inputs, callback);
            finish(callback, frontend, null);
        } catch (Exception failure) {
            finish(callback, frontend, failure);
        }
    }

    private void startEnhanced(String flowId, String chatId, Map<String, Object> inputs,
                               HttpServletResponse response, boolean frontend, SseEmitter emitter, SseStreamCallback callback) {
        ChatObserver observer = new ChatObserver(callback);
        emitter.onCompletion(observer::detach);
        emitter.onTimeout(observer::detach);
        emitter.onError(error -> observer.detach());
        try {
            WorkflowRunService.StreamingRun run = enhanced.startStreaming(flowId, chatId, inputs, observer);
            response.setHeader(RUN_ID_HEADER, run.runId());
            run.completion().whenComplete((unused, failure) -> {
                SseStreamCallback connected = observer.detach();
                if (connected != null) {
                    finish(connected, frontend, failure);
                }
            });
        } catch (WorkflowOverloadedException overloaded) {
            observer.detach();
            callback.abort();
            throw overloaded;
        } catch (RuntimeException failure) {
            observer.detach();
            finish(callback, frontend, failure);
        }
    }

    private void finish(SseStreamCallback callback, boolean frontend, Throwable failure) {
        if (failure == null) {
            if (frontend) {
                callback.callback("workflow_complete", Map.of("status", "success"));
            }
            callback.complete();
            return;
        }
        Throwable cause = failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
        log.error("Workflow chat failed: {}", cause.getMessage(), cause);
        if (frontend) {
            callback.callback("error", Map.of("error", cause.getClass().getSimpleName(),
                    "message", Objects.toString(cause.getMessage(), "")));
        }
        callback.completeWithError(cause);
    }

    private enum Engine {
        LEGACY, ENHANCED;

        static Engine parse(String value) {
            return switch (value) {
                case "legacy" -> LEGACY;
                case "enhanced" -> ENHANCED;
                default -> throw new IllegalArgumentException("Workflow chat engine must be legacy or enhanced");
            };
        }
    }

    private static final class ChatObserver implements StreamCallback {
        private final AtomicReference<SseStreamCallback> connection;

        private ChatObserver(SseStreamCallback callback) {
            connection = new AtomicReference<>(callback);
        }

        @Override
        public void callback(String eventType, Object data) {
            SseStreamCallback callback = connection.get();
            if (callback != null) {
                callback.callback(eventType, data);
            }
        }

        @Override
        public void finished() {
            SseStreamCallback callback = connection.get();
            if (callback != null) {
                callback.finished();
            }
        }

        @Override
        public boolean isActive() {
            SseStreamCallback callback = connection.get();
            return callback != null && callback.isActive();
        }

        private SseStreamCallback detach() {
            return connection.getAndSet(null);
        }
    }
}
