package com.iflytek.astron.workflow.engine.execution;

import com.iflytek.astron.workflow.engine.constants.NodeTypeEnum;
import com.iflytek.astron.workflow.engine.domain.chain.InputItem;
import com.iflytek.astron.workflow.engine.node.impl.condition.IfElseNodeExecutor;
import com.iflytek.astron.workflow.exception.ErrorCode;
import com.iflytek.astron.workflow.exception.NodeCustomException;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

record WorkflowParallelPlan(Map<List<Integer>, Region> regions) {
    static WorkflowParallelPlan compile(WorkflowGraph graph) {
        Map<String, List<WorkflowGraph.Transition>> incoming = new HashMap<>();
        graph.nodeIds().forEach(id -> incoming.put(id, new ArrayList<>()));
        for (String node : graph.nodeIds()) {
            graph.outgoing(node).forEach(edge -> incoming.get(edge.target()).add(edge));
        }
        Map<List<Integer>, Region> regions = new LinkedHashMap<>();
        for (String fork : graph.nodeIds().stream().sorted().toList()) {
            for (List<WorkflowGraph.Transition> outlet : outlets(graph, fork)) {
                if (outlet.size() < 2) {
                    continue;
                }
                List<Region> candidates = new ArrayList<>();
                for (String join : graph.nodeIds()) {
                    if (!fork.equals(join)) {
                        Region candidate = region(graph, incoming, fork, join, outlet);
                        if (candidate != null) {
                            candidates.add(candidate);
                        }
                    }
                }
                candidates.sort(Comparator.comparingInt(candidate -> candidate.members().size()));
                if (candidates.isEmpty() || candidates.size() > 1
                        && candidates.get(0).members().size() == candidates.get(1).members().size()) {
                    throw unsupported("Cannot identify a disjoint fork and join for " + fork + " at edges " + indexes(outlet)
                            + "; branches must reach one join without crossing, nested forks or feedback inside the region");
                }
                Region selected = candidates.getFirst();
                validateReferences(graph, selected);
                regions.put(indexes(outlet), selected);
            }
        }
        for (Region left : regions.values()) {
            for (Region right : regions.values()) {
                if (left != right && (left.members().contains(right.fork())
                        || left.members().contains(right.join()) || right.members().stream().anyMatch(left.members()::contains))) {
                    throw unsupported("Parallel regions overlap at forks " + left.fork() + " and " + right.fork());
                }
            }
        }
        return new WorkflowParallelPlan(Map.copyOf(regions));
    }

    private static Region region(WorkflowGraph graph, Map<String, List<WorkflowGraph.Transition>> incoming,
                                 String fork, String join, List<WorkflowGraph.Transition> outlet) {
        Map<Integer, Set<String>> branches = new LinkedHashMap<>();
        Set<String> members = new HashSet<>();
        for (WorkflowGraph.Transition entry : outlet) {
            if (entry.target().equals(join)) {
                branches.put(entry.edgeIndex(), Set.of());
                continue;
            }
            Set<String> branch = new HashSet<>();
            ArrayDeque<String> queue = new ArrayDeque<>();
            queue.add(entry.target());
            while (!queue.isEmpty()) {
                String node = queue.removeFirst();
                if (node.equals(join) || !branch.add(node)) {
                    continue;
                }
                if (node.equals(fork) || members.contains(node) || outlets(graph, node).stream().anyMatch(edges -> edges.size() > 1)
                        || graph.outgoing(node).isEmpty()) {
                    return null;
                }
                graph.outgoing(node).forEach(edge -> queue.addLast(edge.target()));
            }
            Map<String, Integer> degrees = new HashMap<>();
            for (String node : branch) {
                int degree = 0;
                for (WorkflowGraph.Transition edge : incoming.get(node)) {
                    if (branch.contains(edge.source())) {
                        degree++;
                    } else if (edge.edgeIndex() != entry.edgeIndex()) {
                        return null;
                    }
                }
                degrees.put(node, degree);
                if (degree == 0) {
                    queue.add(node);
                }
            }
            int visited = 0;
            while (!queue.isEmpty()) {
                visited++;
                for (WorkflowGraph.Transition edge : graph.outgoing(queue.removeFirst())) {
                    if (branch.contains(edge.target()) && degrees.merge(edge.target(), -1, Integer::sum) == 0) {
                        queue.add(edge.target());
                    }
                }
            }
            if (visited != branch.size()) {
                return null;
            }
            members.addAll(branch);
            branches.put(entry.edgeIndex(), Set.copyOf(branch));
        }
        if (members.isEmpty() || outlet.stream().map(WorkflowGraph.Transition::target).distinct().count() != outlet.size()) {
            return null;
        }
        return new Region(fork, join, Map.copyOf(branches), Set.copyOf(members));
    }

    private static void validateReferences(WorkflowGraph graph, Region region) {
        for (Set<String> branch : region.branches().values()) {
            for (String id : branch) {
                var node = graph.node(id);
                List<InputItem> inputs = node.getNodeType() == NodeTypeEnum.IF_ELSE
                        ? IfElseNodeExecutor.requiredInputs(node) : node.getData().getInputs();
                if (inputs == null) {
                    continue;
                }
                for (InputItem input : inputs) {
                    var value = input.getSchema().getValue();
                    if (value.isReference() && value.getContent() instanceof Map<?, ?> ref
                            && region.members().contains(ref.get("nodeId")) && !branch.contains(ref.get("nodeId"))) {
                        throw unsupported("Parallel branch node " + id + " reads sibling output " + ref.get("nodeId")
                                + " before join " + region.join());
                    }
                }
            }
        }
    }

    private static List<List<WorkflowGraph.Transition>> outlets(WorkflowGraph graph, String node) {
        Map<Outlet, List<WorkflowGraph.Transition>> grouped = new LinkedHashMap<>();
        boolean conditional = graph.node(node).getNodeType() == NodeTypeEnum.IF_ELSE;
        for (WorkflowGraph.Transition edge : graph.outgoing(node)) {
            String handle = conditional && !edge.failure() ? edge.handle() : null;
            grouped.computeIfAbsent(new Outlet(edge.failure(), handle), ignored -> new ArrayList<>()).add(edge);
        }
        return List.copyOf(grouped.values());
    }

    static List<Integer> indexes(List<WorkflowGraph.Transition> edges) {
        return edges.stream().map(WorkflowGraph.Transition::edgeIndex).toList();
    }

    private static NodeCustomException unsupported(String message) {
        return new NodeCustomException(ErrorCode.UNSUPPORTED_WORKFLOW_GRAPH, message);
    }

    record Region(String fork, String join, Map<Integer, Set<String>> branches, Set<String> members) {
    }

    private record Outlet(boolean failure, String handle) {
    }
}
