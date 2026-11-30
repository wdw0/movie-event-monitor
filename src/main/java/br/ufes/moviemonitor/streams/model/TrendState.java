package br.ufes.moviemonitor.streams.model;

import br.ufes.moviemonitor.model.MovieAlertEvent;
import br.ufes.moviemonitor.model.MovieEvent;

public record TrendState(MovieEvent previous, MovieAlertEvent alert) {
}
