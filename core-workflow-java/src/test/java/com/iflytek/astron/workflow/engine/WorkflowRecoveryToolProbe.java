package com.iflytek.astron.workflow.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.net.InetSocketAddress;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public final class WorkflowRecoveryToolProbe {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private WorkflowRecoveryToolProbe() {
    }

    public static void main(String[] arguments) throws Exception {
        Path output = Path.of(arguments[0]).toAbsolutePath().normalize();
        Files.createDirectories(output);
        Map<String, String> effects = new LinkedHashMap<>();
        List<String> calls = new ArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        String schema = MAPPER.writeValueAsString(Map.of("paths", Map.of("/effect", Map.of("post", Map.of("operationId", "invoke")))));
        server.createContext("/api/v1/tools/versions", exchange -> reply(exchange,
                Map.of("code", 0, "data", Map.of("tools", List.of(Map.of("id", "p5-tool", "schema", schema))))));
        server.createContext("/api/v1/tools/http_run", exchange -> {
            try {
                JsonNode request = MAPPER.readTree(exchange.getRequestBody());
                String header = request.at("/payload/message/header").asText();
                String key = MAPPER.readTree(Base64.getDecoder().decode(header)).path("Idempotency-Key").asText();
                if (!key.matches("[0-9a-f-]{36}:[0-9a-f-]{36}:[0-9a-f]{24}")) {
                    throw new IllegalArgumentException("Missing activation idempotency key");
                }
                String result;
                boolean block;
                synchronized (effects) {
                    calls.add(key);
                    effects.computeIfAbsent(key, ignored -> effects.isEmpty() ? "RETRY" : "PASS");
                    result = effects.get(key);
                    block = calls.size() == 1;
                    write(output.resolve("tool-state.json"), Map.of("pid", ProcessHandle.current().pid(), "calls", List.copyOf(calls),
                            "effects", Map.copyOf(effects), "effectCount", effects.size(), "requestCount", calls.size()));
                    if (block) {
                        write(output.resolve("effect-applied.json"), Map.of("key", key, "effectCount", effects.size(), "requestCount", calls.size()));
                    }
                }
                long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(5);
                while (block && !Files.exists(output.resolve("release-first")) && System.nanoTime() < deadline) {
                    TimeUnit.MILLISECONDS.sleep(25);
                }
                reply(exchange, Map.of("header", Map.of("code", 0), "payload",
                        Map.of("text", Map.of("text", MAPPER.writeValueAsString(Map.of("output", result))))));
            } catch (Exception failure) {
                exchange.close();
            }
        });
        server.createContext("/state", exchange -> {
            synchronized (effects) {
                reply(exchange, Map.of("calls", calls, "effects", effects, "effectCount", effects.size(), "requestCount", calls.size()));
            }
        });
        server.start();
        write(output.resolve("tool-ready.json"), Map.of("pid", ProcessHandle.current().pid(), "endpoint", "http://127.0.0.1:" + server.getAddress().getPort()));
        new CountDownLatch(1).await();
    }

    private static void reply(HttpExchange exchange, Object value) throws IOException {
        byte[] bytes = MAPPER.writeValueAsBytes(value);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    private static void write(Path path, Object value) throws IOException {
        Files.writeString(path, MAPPER.writeValueAsString(value), StandardCharsets.UTF_8);
    }
}
