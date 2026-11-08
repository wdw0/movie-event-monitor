package br.ufes.moviemonitor.dashboard;

import br.ufes.moviemonitor.config.Config;
import br.ufes.moviemonitor.config.Json;
import br.ufes.moviemonitor.model.DerivedEvent;
import br.ufes.moviemonitor.model.MovieEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Read-only HTTP view backed by an independent Kafka consumer group. */
public final class DashboardServer {
    private static final List<String> EXPECTED_GROUPS = List.of("movie-rating-monitor", "movie-popularity-monitor",
            "movie-release-monitor", "movie-event-analyzer", "movie-action-consumer", "movie-dashboard");

    private DashboardServer() {}

    public static void main(String[] args) throws Exception {
        DashboardState state = new DashboardState();
        Thread consumerThread = new Thread(() -> consume(state), "movie-dashboard-consumer");
        consumerThread.setDaemon(true);
        consumerThread.start();

        int port = Config.integer("DASHBOARD_PORT", 8080);
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        ObjectMapper mapper = Json.mapper();
        server.createContext("/api/health", exchange -> respond(exchange, mapper, Map.of("status", kafkaOnline(), "consumerGroup", "movie-dashboard")));
        server.createContext("/api/snapshot", exchange -> respond(exchange, mapper, Map.of("data", state.snapshot(), "kafka", kafkaSnapshot())));
        server.createContext("/recommendations.js", DashboardServer::serveRecommendations);
        server.createContext("/", DashboardServer::serveIndex);
        server.setExecutor(Executors.newCachedThreadPool());
        server.start();
        System.out.println("Dashboard available at http://localhost:" + port);
    }

    private static void consume(DashboardState state) {
        var parseMovie = Json.reader(MovieEvent.class);
        var parseDerived = Json.reader(DerivedEvent.class);
        try (var consumer = br.ufes.moviemonitor.config.KafkaSupport.consumer("movie-dashboard")) {
            Map<String, Consumer<String>> handlers = Map.of(
                    Config.MOVIE_TOPIC, value -> state.acceptMovie(parseMovie.apply(value)),
                    Config.DERIVED_TOPIC, value -> state.acceptDerived(parseDerived.apply(value)));
            consumer.subscribe(List.of(Config.MOVIE_TOPIC, Config.DERIVED_TOPIC));
            System.out.println("Dashboard consumer subscribed to " + Config.MOVIE_TOPIC + " and " + Config.DERIVED_TOPIC);
            br.ufes.moviemonitor.config.KafkaSupport.consumeLoop(consumer, records -> records
                    .forEach(record -> handlers.getOrDefault(record.topic(), value -> {}).accept(record.value())));
        } catch (Exception e) {
            System.err.println("Dashboard Kafka consumer stopped: " + e.getMessage());
        }
    }

    private static Map<String, Object> kafkaSnapshot() {
        Map<String, Object> result = new LinkedHashMap<>();
        List<Map<String, Object>> brokers = new ArrayList<>();
        List<Map<String, Object>> topics = new ArrayList<>();
        Map<String, String> groups = new LinkedHashMap<>();
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, Config.BOOTSTRAP,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 2000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000))) {
            try {
                var nodes = admin.describeCluster().nodes().get(3, TimeUnit.SECONDS);
                nodes.stream().sorted(Comparator.comparingInt(Node::id))
                        .map(DashboardServer::brokerRow)
                        .forEach(brokers::add);
                result.put("online", !nodes.isEmpty());
            } catch (Exception e) {
                result.put("online", false);
            }
            if (Boolean.TRUE.equals(result.get("online"))) {
                try {
                    var topicDescriptions = admin.describeTopics(List.of(Config.MOVIE_TOPIC, Config.DERIVED_TOPIC))
                            .allTopicNames().get(3, TimeUnit.SECONDS);
                    Stream.of(Config.MOVIE_TOPIC, Config.DERIVED_TOPIC)
                            .map(topicDescriptions::get)
                            .filter(Objects::nonNull)
                            .map(DashboardServer::topicRow)
                            .forEach(topics::add);
                } catch (Exception ignored) {
                    // Cluster connectivity is reported separately from topic metadata availability.
                }
                try {
                    Set<String> activeGroups = admin.listConsumerGroups().all().get(3, TimeUnit.SECONDS).stream()
                            .map(listing -> listing.groupId())
                            .collect(Collectors.toSet());
                    EXPECTED_GROUPS.forEach(group -> groups.put(group, activeGroups.contains(group) ? "SEEN" : "NOT SEEN"));
                } catch (Exception ignored) {
                    EXPECTED_GROUPS.forEach(group -> groups.put(group, "UNKNOWN"));
                }
            }
        } catch (Exception e) {
            result.put("online", false);
        }
        EXPECTED_GROUPS.forEach(group -> groups.putIfAbsent(group, "UNKNOWN"));
        result.put("brokers", brokers);
        result.put("topics", topics);
        result.put("consumerGroups", groups);
        return result;
    }

    private static Map<String, Object> brokerRow(Node node) {
        return Map.of("id", node.id(), "host", node.host(), "port", node.port(), "status", "ONLINE");
    }

    private static Map<String, Object> topicRow(TopicDescription topic) {
        int replication = topic.partitions().stream().mapToInt(p -> p.replicas().size()).max().orElse(0);
        return Map.of("name", topic.name(), "partitions", topic.partitions().size(), "replication", replication);
    }

    private static String kafkaOnline() {
        return Boolean.TRUE.equals(kafkaSnapshot().get("online")) ? "ONLINE" : "OFFLINE";
    }

    private static void respond(HttpExchange exchange, ObjectMapper mapper, Object body) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(405, -1);
            return;
        }
        byte[] bytes = mapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        exchange.sendResponseHeaders(200, bytes.length);
        try (var out = exchange.getResponseBody()) { out.write(bytes); }
    }

    private static void serveIndex(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(405, -1);
            return;
        }
        String path = exchange.getRequestURI().getPath();
        if (!path.equals("/") && !path.equals("/index.html")) {
            exchange.sendResponseHeaders(404, -1);
            return;
        }
        try (var input = DashboardServer.class.getResourceAsStream("/dashboard/index.html")) {
            if (input == null) { exchange.sendResponseHeaders(404, -1); return; }
            byte[] bytes = input.readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", "text/html; charset=utf-8");
            exchange.sendResponseHeaders(200, bytes.length);
            try (var out = exchange.getResponseBody()) { out.write(bytes); }
        }
    }

    private static void serveRecommendations(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(405, -1);
            return;
        }
        try (var input = DashboardServer.class.getResourceAsStream("/dashboard/recommendations.js")) {
            if (input == null) { exchange.sendResponseHeaders(404, -1); return; }
            byte[] bytes = input.readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", "text/javascript; charset=utf-8");
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            exchange.sendResponseHeaders(200, bytes.length);
            try (var out = exchange.getResponseBody()) { out.write(bytes); }
        }
    }
}
