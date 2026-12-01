package com.iflytek.astron.workflow.controller;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.iflytek.astron.workflow.engine.domain.WorkflowDSL;
import com.iflytek.astron.workflow.engine.execution.WorkflowExecutionLimits;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunEvent;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunService;
import com.iflytek.astron.workflow.engine.execution.WorkflowRunSnapshot;
import com.iflytek.astron.workflow.engine.execution.WorkflowCheckpointException;
import com.iflytek.astron.workflow.engine.execution.WorkflowRecovery;
import com.iflytek.astron.workflow.exception.NodeCustomException;
import com.iflytek.astron.workflow.exception.ErrorCode;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.Set;

@RestController
@RequestMapping("/api/workflow/runs")
public class WorkflowRunController {
    private final WorkflowRunService runs;

    public WorkflowRunController(WorkflowRunService runs) {
        this.runs = runs;
    }

    @PostMapping
    public ResponseEntity<Map<String, String>> start(@RequestBody StartRequest request) {
        String runId = runs.start(request.definition(), request.flowId(), request.chatId(), request.inputs(),
                request.limits(), request.breakpoints(), request.recovery(), request.parallel());
        return ResponseEntity.accepted().body(Map.of("runId", runId));
    }

    @GetMapping("/{runId}")
    public WorkflowRunSnapshot get(@PathVariable String runId) {
        return runs.get(runId);
    }

    @PostMapping("/{runId}/pause")
    public ResponseEntity<Void> pause(@PathVariable String runId) {
        runs.pause(runId);
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/{runId}/resume")
    public ResponseEntity<Void> resume(@PathVariable String runId) {
        runs.resume(runId);
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/{runId}/cancel")
    public ResponseEntity<Void> cancel(@PathVariable String runId) {
        runs.cancel(runId);
        return ResponseEntity.accepted().build();
    }

    @GetMapping("/{runId}/events")
    public List<WorkflowRunEvent> events(@PathVariable String runId, @RequestParam(defaultValue = "0") long after,
                                         @RequestParam(defaultValue = "100") int limit) {
        return runs.events(runId, after, limit);
    }

    @PostMapping("/{runId}/recover")
    public WorkflowRunSnapshot recover(@PathVariable String runId) {
        return runs.recover(runId);
    }

    @PostMapping("/{runId}/executions/{executionId}/resolve")
    public WorkflowRunSnapshot resolve(@PathVariable String runId, @PathVariable String executionId,
                                        @RequestBody WorkflowRecovery.Request request) {
        runs.resolve(runId, executionId, request);
        return runs.get(runId);
    }

    @ExceptionHandler(NodeCustomException.class)
    public ResponseEntity<Map<String, Object>> workflowError(NodeCustomException error) {
        HttpStatus status = error.getCode() == ErrorCode.WORKFLOW_RUN_NOT_FOUND.getCode()
                || error.getCode() == ErrorCode.FLOW_NOT_FOUND_ERROR.getCode() ? HttpStatus.NOT_FOUND
                : error.getCode() == ErrorCode.WORKFLOW_INVALID_RUN_STATE.getCode()
                || error.getCode() == ErrorCode.WORKFLOW_RECOVERY_REQUIRED.getCode()
                || error.getCode() == ErrorCode.WORKFLOW_RETRY_EXHAUSTED.getCode() ? HttpStatus.CONFLICT : HttpStatus.BAD_REQUEST;
        return ResponseEntity.status(status).body(Map.of("code", error.getCode(), "message", error.getMessage()));
    }

    @ExceptionHandler(WorkflowCheckpointException.class)
    public ResponseEntity<Map<String, Object>> checkpointError(WorkflowCheckpointException error) {
        HttpStatus status = error.getCode() == ErrorCode.WORKFLOW_CHECKPOINT_STORAGE_ERROR ? HttpStatus.SERVICE_UNAVAILABLE : HttpStatus.CONFLICT;
        return ResponseEntity.status(status).body(Map.of("code", error.getCode().getCode(), "message", error.getMessage()));
    }

    public record StartRequest(WorkflowDSL definition, @JsonAlias("flow_id") String flowId, String chatId,
                               Map<String, Object> inputs, WorkflowExecutionLimits limits, Set<String> breakpoints,
                               WorkflowRecovery.Options recovery, boolean parallel) {
        public StartRequest(WorkflowDSL definition, String flowId, String chatId, Map<String, Object> inputs,
                            WorkflowExecutionLimits limits, Set<String> breakpoints) {
            this(definition, flowId, chatId, inputs, limits, breakpoints, null, false);
        }

        public StartRequest(WorkflowDSL definition, String flowId, String chatId, Map<String, Object> inputs,
                            WorkflowExecutionLimits limits, Set<String> breakpoints, WorkflowRecovery.Options recovery) {
            this(definition, flowId, chatId, inputs, limits, breakpoints, recovery, false);
        }
    }
}
