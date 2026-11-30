package br.ufes.moviemonitor.streams.model;

import java.time.Instant;

public record MovieInterval(int movieId, String title, Instant start, Instant end) {
}
