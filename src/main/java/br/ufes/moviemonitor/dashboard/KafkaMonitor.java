package br.ufes.moviemonitor.dashboard;

import br.ufes.moviemonitor.config.Config;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;

public final class KafkaMonitor {
    private static final long TIMEOUT_SECONDS = 3;
    private static final List<String> GROUPS = List.of("movie-rating-monitor", "movie-popularity-monitor",
            "movie-release-monitor", Config.STREAMS_APPLICATION_ID, "movie-action-consumer", Config.DASHBOARD_GROUP);
    private static final Map<String, Set<String>> GROUP_TOPICS = Map.of(
            "movie-rating-monitor", Set.of(Config.MOVIE_TOPIC),
            "movie-popularity-monitor", Set.of(Config.MOVIE_TOPIC),
            "movie-release-monitor", Set.of(Config.MOVIE_TOPIC),
            Config.STREAMS_APPLICATION_ID, Set.of(Config.MOVIE_TOPIC),
            "movie-action-consumer", Set.of(Config.DERIVED_TOPIC),
            Config.DASHBOARD_GROUP, Set.of(Config.MOVIE_TOPIC, Config.DERIVED_TOPIC));

    public KafkaSnapshot snapshot() {
        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, Config.BOOTSTRAP);
        properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 2500);
        properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000);
        try (Admin admin = Admin.create(properties)) {
            List<Node> nodes = new ArrayList<>(admin.describeCluster().nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            nodes.sort(Comparator.comparingInt(Node::id));
            var descriptions = admin.describeTopics(List.of(Config.MOVIE_TOPIC, Config.DERIVED_TOPIC))
                    .allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            List<BrokerView> brokers = nodes.stream().map(node -> new BrokerView(node.id(), node.host(), node.port(), true)).toList();
            List<TopicView> topics = new ArrayList<>();
            descriptions.forEach((name, description) -> {
                int replicas = description.partitions().stream().mapToInt(p -> p.replicas().size()).min().orElse(0);
                int underReplicated = (int) description.partitions().stream().filter(p -> p.isr().size() < p.replicas().size()).count();
                topics.add(new TopicView(name, description.partitions().size(), replicas, underReplicated));
            });
            topics.sort(Comparator.comparing(TopicView::name));
            String clusterId = admin.describeCluster().clusterId().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return new KafkaSnapshot(true, clusterId, nodes.size(), brokers, topics, Instant.now(), null);
        } catch (Exception e) {
            return new KafkaSnapshot(false, null, 0, List.of(), List.of(), Instant.now(), "Kafka is not reachable");
        }
    }

    public List<ConsumerGroupView> consumerGroups() {
        Thread currentThread = Thread.currentThread();
        ClassLoader previousContextLoader = currentThread.getContextClassLoader();
        currentThread.setContextClassLoader(KafkaMonitor.class.getClassLoader());
        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, Config.BOOTSTRAP);
        properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 2500);
        properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000);
        try (Admin admin = Admin.create(properties)) {
            Set<String> existing = new HashSet<>();
            admin.listConsumerGroups().all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .forEach(group -> existing.add(group.groupId()));
            Map<String, org.apache.kafka.clients.admin.ConsumerGroupDescription> descriptions = new HashMap<>();
            if (!existing.isEmpty()) {
                descriptions.putAll(admin.describeConsumerGroups(existing).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            }

            Map<TopicPartition, OffsetSpec> latestRequests = topicPartitions(admin).stream()
                    .collect(java.util.stream.Collectors.toMap(tp -> tp, ignored -> OffsetSpec.latest()));
            Map<TopicPartition, Long> latestOffsets = new HashMap<>();
            if (!latestRequests.isEmpty()) {
                admin.listOffsets(latestRequests).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .forEach((partition, info) -> latestOffsets.put(partition, info.offset()));
            }

            List<ConsumerGroupView> result = new ArrayList<>();
            for (String group : GROUPS) {
                String status = existing.contains(group) ? descriptions.get(group).groupState().toString() : "NOT_STARTED";
                int members = existing.contains(group) ? descriptions.get(group).members().size() : 0;
                Map<TopicPartition, OffsetAndMetadata> commits;
                try {
                    commits = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    commits = Map.of();
                }
                Set<String> groupTopics = GROUP_TOPICS.getOrDefault(group, Set.of());
                Long lag = null;
                Long committedOffset = null;
                if (!commits.isEmpty()) {
                    long totalLag = 0;
                    long totalCommitted = 0;
                    for (var entry : latestOffsets.entrySet()) {
                        if (!groupTopics.contains(entry.getKey().topic())) continue;
                        OffsetAndMetadata committed = commits.get(entry.getKey());
                        long offset = committed == null ? 0 : committed.offset();
                        totalCommitted += offset;
                        totalLag += Math.max(0, entry.getValue() - offset);
                    }
                    lag = totalLag;
                    committedOffset = totalCommitted;
                }
                result.add(new ConsumerGroupView(group, status, members, lag, committedOffset));
            }
            return result;
        } catch (Exception e) {
            System.err.println("Could not read Kafka consumer groups: " + e);
            if (e.getCause() != null) System.err.println("Kafka admin cause: " + e.getCause());
            return GROUPS.stream().map(group -> new ConsumerGroupView(group, "UNAVAILABLE", 0, null, null)).toList();
        } finally {
            currentThread.setContextClassLoader(previousContextLoader);
        }
    }

    private List<TopicPartition> topicPartitions(Admin admin) throws Exception {
        var descriptions = admin.describeTopics(List.of(Config.MOVIE_TOPIC, Config.DERIVED_TOPIC))
                .allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        return descriptions.values().stream().flatMap(description -> description.partitions().stream()
                .map(partition -> new TopicPartition(description.name(), partition.partition()))).toList();
    }

    public record BrokerView(int id, String host, int port, boolean online) {}
    public record TopicView(String name, int partitions, int replicationFactor, int underReplicatedPartitions) {}
    public record KafkaSnapshot(boolean online, String clusterId, int connectedBrokers, List<BrokerView> brokers,
                                List<TopicView> topics, Instant checkedAt, String message) {}
    public record ConsumerGroupView(String group, String status, int members, Long lag, Long committedOffset) {}
}
