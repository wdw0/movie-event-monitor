package br.ufes.moviemonitor.config;

import java.math.BigDecimal;

/**
 * Configuração lida do ambiente na inicialização.
 *
 * MONITOR_MODE (sim | real) centraliza o isolamento entre os ambientes: define tópicos,
 * application.id do Kafka Streams, grupo de consumo do dashboard e a fonte esperada das observações.
 */
public final class Config {
    private Config() {}
    public static String get(String name, String fallback) { return System.getenv().getOrDefault(name, fallback); }
    public static int integer(String name, int fallback) { return Integer.parseInt(get(name, Integer.toString(fallback))); }
    public static double decimal(String name, double fallback) { return Double.parseDouble(get(name, Double.toString(fallback))); }

    /** Limiar de regra CEP: decimal exato e obrigatoriamente positivo. */
    public static BigDecimal threshold(String name, String fallback) {
        BigDecimal value = new BigDecimal(get(name, fallback).trim());
        if (value.signum() <= 0) throw new IllegalStateException(name + " must be positive, got " + value);
        return value;
    }

    public static final String BOOTSTRAP = get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9094,localhost:9096");

    public static final String MODE = mode(get("MONITOR_MODE", "sim"));
    public static final boolean SIMULATION = MODE.equals("sim");
    public static final String SOURCE = SIMULATION ? "SIMULATION" : "TMDB";
    public static final String MOVIE_TOPIC = SIMULATION ? "sim.movie-events" : "movie-events";
    public static final String DERIVED_TOPIC = SIMULATION ? "sim.movie-derived-events" : "movie-derived-events";
    public static final String STREAMS_APPLICATION_ID = SIMULATION ? "movie-monitor-v2-sim" : "movie-monitor-v2-live";
    public static final String DASHBOARD_GROUP = "movie-dashboard-" + MODE;

    public static final int DASHBOARD_PORT = integer("DASHBOARD_PORT", 8080);
    public static final int STREAMS_REPLICATION_FACTOR = integer("STREAMS_REPLICATION_FACTOR", 3);
    public static final String STREAMS_STATE_DIR = get("KAFKA_STREAMS_STATE_DIR", "target/kafka-streams-state");

    private static String mode(String value) {
        String mode = value.trim().toLowerCase();
        if (!mode.equals("sim") && !mode.equals("real"))
            throw new IllegalStateException("MONITOR_MODE must be 'sim' or 'real', got '" + value + "'");
        return mode;
    }
}
