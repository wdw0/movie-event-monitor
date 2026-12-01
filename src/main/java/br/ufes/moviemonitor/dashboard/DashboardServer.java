package br.ufes.moviemonitor.dashboard;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.config.Json;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

public final class DashboardServer {
    private final DashboardState state = new DashboardState();
    private final KafkaMonitor kafkaMonitor = new KafkaMonitor();
    private final AtomicReference<KafkaMonitor.KafkaSnapshot> kafka = new AtomicReference<>(
            new KafkaMonitor.KafkaSnapshot(false, null, 0, java.util.List.of(), java.util.List.of(), null, "Checking Kafka"));

    public static void main(String[] args) throws Exception { new DashboardServer().start(); }

    private void start() throws IOException {
        DashboardConsumer kafkaConsumer = new DashboardConsumer(state);
        Thread consumer = new Thread(kafkaConsumer, "movie-dashboard-consumer");
        consumer.setDaemon(true);
        consumer.start();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            kafkaConsumer.shutdown();
            try { consumer.join(5000); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
        }));

        var monitor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "movie-dashboard-kafka-health");
            thread.setDaemon(true);
            return thread;
        });
        monitor.scheduleAtFixedRate(() -> kafka.set(kafkaMonitor.snapshot()), 0, 5, java.util.concurrent.TimeUnit.SECONDS);

        HttpServer server = HttpServer.create(new InetSocketAddress(Config.DASHBOARD_PORT), 0);
        server.createContext("/api/", this::api);
        server.createContext("/assets/", this::asset);
        server.createContext("/", this::home);
        server.setExecutor(Executors.newFixedThreadPool(8));
        server.start();
        System.out.println("Movie Event Monitor dashboard: http://localhost:" + Config.DASHBOARD_PORT);
    }

    private void api(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) { send(exchange, 405, "application/json", "{\"error\":\"Method not allowed\"}"); return; }
        String path = exchange.getRequestURI().getPath();
        Object response = switch (path) {
            case "/api/health" -> new Health(true, kafka.get().online(), kafka.get().checkedAt());
            case "/api/stats" -> state.overview();
            case "/api/movies" -> state.movies();
            case "/api/events" -> state.events();
            case "/api/popularity" -> state.popularityHistory();
            case "/api/kafka" -> kafka.get();
            case "/api/consumer-groups" -> kafkaMonitor.consumerGroups();
            default -> null;
        };
        if (response == null) { send(exchange, 404, "application/json", "{\"error\":\"Not found\"}"); return; }
        send(exchange, 200, "application/json; charset=utf-8", Json.mapper().writeValueAsString(response));
    }

    private void home(HttpExchange exchange) throws IOException { serveResource(exchange, "/static/index.html", "text/html; charset=utf-8"); }

    private void asset(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        if (path.equals("/assets/app.js")) serveResource(exchange, "/static/app.js", "text/javascript; charset=utf-8");
        else if (path.equals("/assets/styles.css")) serveResource(exchange, "/static/styles.css", "text/css; charset=utf-8");
        else send(exchange, 404, "text/plain; charset=utf-8", "Not found");
    }

    private void serveResource(HttpExchange exchange, String path, String contentType) throws IOException {
        try (InputStream input = DashboardServer.class.getResourceAsStream(path)) {
            if (input == null) { send(exchange, 404, "text/plain; charset=utf-8", "Dashboard assets are missing"); return; }
            send(exchange, 200, contentType, new String(input.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    private void send(HttpExchange exchange, int status, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        try (var output = exchange.getResponseBody()) { output.write(bytes); }
    }

    private record Health(boolean serviceOnline, boolean kafkaOnline, java.time.Instant checkedAt) {}
}
