package br.ufes.moviemonitor.streams.model;

import br.ufes.moviemonitor.model.MovieAlertEvent;

public record RatingStreakState(int consecutiveHighRatings, boolean alertEmitted, MovieAlertEvent alert) {
}
