package com.hydra;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.BufferedReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.concurrent.Executors;

/**
 * A native, high-performance HTTP Ingestor server using JDK's built-in HttpServer.
 * Receives POST log streams, publishes to the lock-free Ring Buffer,
 * and replies instantly with HTTP 202 Accepted.
 */
public class IngestServer {
    private static final int PORT = 7070;
    private static final int BUFFER_CAPACITY = 1024;
    private static final RingBuffer<LogEvent> ringBuffer = new RingBuffer<>(BUFFER_CAPACITY, LogEvent::new);
    private static final String STORAGE_FILE = "target/ingested_logs.log";

    public static void main(String[] args) throws Exception {
        System.out.println("🔥 Hydra Ingestion Engine starting...");
        
        // 1. Start the asynchronous batch flusher thread
        startBatchFlusher();

        // 2. Start the JDK HTTP server with a cached thread pool executor
        HttpServer server = HttpServer.create(new InetSocketAddress(PORT), 0);
        server.createContext("/ingest", new IngestHandler());
        server.setExecutor(Executors.newCachedThreadPool()); // Process requests concurrently
        
        System.out.println("🚀 Hydra Ingestor listening on http://127.0.0.1:" + PORT);
        server.start();

        // Keep server running
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n🧹 Shutting down Ingestor...");
            server.stop(1);
        }));
    }

    /**
     * Spawns a background thread that periodically drains the Ring Buffer and flushes logs to disk.
     */
    private static void startBatchFlusher() {
        Thread flusher = new Thread(() -> {
            // Pre-allocate batch containers to avoid heap instantiation churn
            LogEvent[] batch = new LogEvent[128];
            for (int i = 0; i < 128; i++) {
                batch[i] = new LogEvent();
            }

            try {
                Files.createDirectories(Paths.get("target"));
            } catch (IOException e) {
                // Ignore
            }

            System.out.println("💾 Batch flusher thread active. Writing to file: " + STORAGE_FILE);

            while (true) {
                try {
                    int drained = ringBuffer.drain(batch, 128);
                    if (drained > 0) {
                        System.out.printf("📥 Batch Ingestor: Flushing %d events to storage...%n", drained);
                        
                        try (FileWriter fw = new FileWriter(STORAGE_FILE, true);
                             PrintWriter pw = new PrintWriter(fw)) {
                            for (int i = 0; i < drained; i++) {
                                pw.println(batch[i].toString());
                            }
                        } catch (IOException e) {
                            System.err.println("⚠️ Storage write failed: " + e.getMessage());
                        }
                    }
                    
                    Thread.sleep(200); // Poll queue every 200ms
                } catch (InterruptedException e) {
                    break;
                }
            }
        });
        flusher.setDaemon(true);
        flusher.start();
    }

    /**
     * HTTP Handler parsing JSON payload directly and writing it to the Ring Buffer.
     */
    private static class IngestHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            // Enforce endpoint POST rules
            if (!exchange.getRequestMethod().equalsIgnoreCase("POST")) {
                sendResponse(exchange, 405, "Method Not Allowed");
                return;
            }

            // Read raw body request
            StringBuilder bodyBuilder = new StringBuilder();
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(exchange.getRequestBody(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    bodyBuilder.append(line);
                }
            }

            String json = bodyBuilder.toString();

            // Fast manual JSON parser avoiding dependency bloat
            String level = extractJsonVal(json, "level");
            String message = extractJsonVal(json, "message");
            String service = extractJsonVal(json, "service");
            String tsStr = extractJsonVal(json, "timestamp");
            long timestamp = tsStr != null ? Long.parseLong(tsStr) : System.currentTimeMillis();

            if (level == null || message == null || service == null) {
                sendResponse(exchange, 400, "Invalid JSON payload structure");
                return;
            }

            // Attempt lock-free publish to Ring Buffer
            boolean accepted = ringBuffer.publish(level, message, service, timestamp);

            if (accepted) {
                // Accepted in buffer, will process asynchronously
                sendResponse(exchange, 202, "Log event queued");
            } else {
                // Buffer full: apply backpressure by refusing with HTTP 429
                sendResponse(exchange, 429, "Buffer overflow: Ingestor queue full");
            }
        }

        private String extractJsonVal(String json, String key) {
            String quoteKey = "\"" + key + "\"";
            int keyIndex = json.indexOf(quoteKey);
            if (keyIndex == -1) return null;

            int valStart = json.indexOf(":", keyIndex) + 1;
            if (valStart == 0) return null;

            // Trim leading whitespaces
            while (valStart < json.length() && Character.isWhitespace(json.charAt(valStart))) {
                valStart++;
            }

            if (json.charAt(valStart) == '"') {
                int valEnd = json.indexOf("\"", valStart + 1);
                return (valEnd != -1) ? json.substring(valStart + 1, valEnd) : null;
            } else {
                int valEnd = valStart;
                while (valEnd < json.length() && (Character.isDigit(json.charAt(valEnd)) || json.charAt(valEnd) == '.')) {
                    valEnd++;
                }
                return (valStart != valEnd) ? json.substring(valStart, valEnd) : null;
            }
        }

        private void sendResponse(HttpExchange exchange, int statusCode, String responseMessage) throws IOException {
            byte[] responseBytes = responseMessage.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(statusCode, responseBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(responseBytes);
            }
        }
    }
}
