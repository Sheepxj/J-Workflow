package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.exception.ErrorCode;
import lombok.Getter;

@Getter
public final class WorkflowCheckpointException extends RuntimeException {
    private final ErrorCode code;

    public WorkflowCheckpointException(ErrorCode code, String message) {
        super(message);
        this.code = code;
    }

    public WorkflowCheckpointException(ErrorCode code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }
}
