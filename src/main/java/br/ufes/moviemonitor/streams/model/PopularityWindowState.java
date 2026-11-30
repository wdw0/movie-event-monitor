package br.ufes.moviemonitor.streams.model;

import br.ufes.moviemonitor.model.MovieAlertEvent;

public record PopularityWindowState(long observations, double baseline, double peak,
                                    boolean alertEmitted, MovieAlertEvent alert) {
}
