package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.engine.execution.WorkflowGraphRun.Token;
import com.iflytek.astron.workflow.engine.util.JsonSnapshot;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public record WorkflowParallelState(boolean enabled, Batch batch) {
    static WorkflowParallelState serial() {
        return new WorkflowParallelState(false, null);
    }

    public record Batch(String id, String forkExecutionId, String joinNodeId, Frame baseline, List<Branch> branches) {
        public Batch {
            branches = List.copyOf(branches);
        }

        Batch replace(Branch replacement) {
            return new Batch(id, forkExecutionId, joinNodeId, baseline, branches.stream()
                    .map(branch -> branch.edgeIndex() == replacement.edgeIndex() ? replacement : branch).toList());
        }
    }

    public record Branch(int edgeIndex, Token token, String executionId, boolean arrived, Frame writes, Failure failure) {
        Branch reserve(String id) {
            return new Branch(edgeIndex, token, id, arrived, writes, failure);
        }

        Branch advance(Token successor, boolean atJoin) {
            return new Branch(edgeIndex, successor, null, atJoin, writes, null);
        }

        Branch write(String nodeId, String id, Map<String, Object> outputs) {
            return new Branch(edgeIndex, token, executionId, arrived,
                    writes.overlay(new Frame(Map.of(nodeId, JsonSnapshot.copy(outputs)), Map.of(nodeId, id))), failure);
        }

        Branch failed(int code, String message) {
            return new Branch(edgeIndex, token, executionId, arrived, writes, new Failure(code, message));
        }
    }

    public record Failure(int code, String message) {
    }

    public record Frame(Map<String, Map<String, Object>> variables, Map<String, String> producers) {
        public Frame {
            var copied = new LinkedHashMap<String, Map<String, Object>>();
            variables.forEach((node, outputs) -> copied.put(node, JsonSnapshot.copy(outputs)));
            variables = Map.copyOf(copied);
            producers = Map.copyOf(producers);
        }

        static Frame empty() {
            return new Frame(Map.of(), Map.of());
        }

        Frame without(Set<String> nodes) {
            var remaining = new LinkedHashMap<>(variables);
            var remainingProducers = new LinkedHashMap<>(producers);
            remaining.keySet().removeAll(nodes);
            remainingProducers.keySet().removeAll(nodes);
            return new Frame(remaining, remainingProducers);
        }

        Frame overlay(Frame writes) {
            var merged = new LinkedHashMap<>(variables);
            var mergedProducers = new LinkedHashMap<>(producers);
            merged.putAll(writes.variables());
            mergedProducers.putAll(writes.producers());
            return new Frame(merged, mergedProducers);
        }
    }
}
