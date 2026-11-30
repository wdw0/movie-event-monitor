package br.ufes.moviemonitor.config;

public final class Config {
    private Config() {}
    public static String get(String name, String fallback) { return System.getenv().getOrDefault(name, fallback); }
    public static int integer(String name, int fallback) { return Integer.parseInt(get(name, Integer.toString(fallback))); }
    public static double decimal(String name, double fallback) { return Double.parseDouble(get(name, Double.toString(fallback))); }
    public static final String BOOTSTRAP = get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9094,localhost:9096");
    public static final String MOVIE_TOPIC = get("MOVIE_EVENTS_TOPIC", "movie-events");
    public static final String DERIVED_TOPIC = get("MOVIE_DERIVED_EVENTS_TOPIC", "movie-derived-events");
    public static final String DASHBOARD_GROUP = get("DASHBOARD_CONSUMER_GROUP", "movie-dashboard");
    public static final int DASHBOARD_PORT = integer("DASHBOARD_PORT", 8080);
    public static final String STREAMS_APPLICATION_ID = get("STREAMS_APPLICATION_ID", "movie-streams-cep-v2");
    public static final int STREAMS_REPLICATION_FACTOR = integer("STREAMS_REPLICATION_FACTOR", 3);
    public static final String STREAMS_STATE_DIR = get("KAFKA_STREAMS_STATE_DIR", "target/kafka-streams-state");
    public static final int CEP_WINDOW_MS = integer("CEP_WINDOW_MS", 300_000);
    public static final int ALLEN_JOIN_WINDOW_MS = integer("ALLEN_JOIN_WINDOW_MS", 60_000);
    public static final int RATING_STREAK_MIN_EVENTS = integer("RATING_STREAK_MIN_EVENTS", 3);
    public static final double POPULARITY_SURGE_FACTOR = decimal("POPULARITY_SURGE_FACTOR", 1.5);
    public static final double POPULARITY_SURGE_MIN_DELTA = decimal("POPULARITY_SURGE_MIN_DELTA", 10.0);
    public static final int SYNTHETIC_INTERVAL_MS = integer("SYNTHETIC_INTERVAL_MS", 5_000);
}
