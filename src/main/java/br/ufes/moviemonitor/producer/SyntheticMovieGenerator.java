package br.ufes.moviemonitor.producer;

import br.ufes.moviemonitor.model.MovieEvent;

import java.time.Instant;
import java.util.List;

/** Repeatable, movie-like observations designed to exercise the Kafka Streams CEP rules. */
public final class SyntheticMovieGenerator {
    private static final int CYCLE_LENGTH = 8;
    private static final double[] RATING_VARIATION = {-0.1, 0.0, 0.1, 0.1, 0.0, -0.1, -0.2, -0.1};
    private static final double[] POPULARITY_VARIATION = {-0.8, -0.2, 0.4, 1.2, 1.5, 1.0, 0.2, -0.3};
    private static final List<MovieProfile> CATALOG = List.of(
            new MovieProfile(7001, "Dune: Part Two", "2024-03-01", 7.8, 18500, 122.0, Pattern.TREND),
            new MovieProfile(7101, "Barbie", "2023-07-21", 7.0, 24000, 110.0, Pattern.SURGE),
            new MovieProfile(7201, "Oppenheimer", "2023-07-21", 8.3, 21000, 88.0, Pattern.RATING_STREAK),
            new MovieProfile(7301, "Spider-Man: Across the Spider-Verse", "2023-06-02", 8.1, 16500, 94.0, Pattern.ALLEN_OVERLAP),
            new MovieProfile(7401, "Inside Out 2", "2024-06-14", 7.6, 12500, 76.0, Pattern.STEADY),
            new MovieProfile(7402, "The Batman", "2022-03-04", 7.7, 18500, 71.0, Pattern.STEADY),
            new MovieProfile(7403, "Top Gun: Maverick", "2022-05-27", 8.2, 22000, 68.0, Pattern.STEADY),
            new MovieProfile(7404, "Everything Everywhere All at Once", "2022-03-25", 7.8, 11500, 62.0, Pattern.STEADY),
            new MovieProfile(7405, "Poor Things", "2023-12-08", 7.7, 7200, 58.0, Pattern.STEADY),
            new MovieProfile(7406, "The Boy and the Heron", "2023-12-08", 7.5, 5900, 54.0, Pattern.STEADY),
            new MovieProfile(7407, "Godzilla Minus One", "2023-12-01", 7.6, 6800, 51.0, Pattern.STEADY),
            new MovieProfile(7408, "The Super Mario Bros. Movie", "2023-04-05", 7.1, 13000, 49.0, Pattern.STEADY),
            new MovieProfile(7409, "Avatar: The Way of Water", "2022-12-16", 7.6, 19000, 46.0, Pattern.STEADY),
            new MovieProfile(7410, "John Wick: Chapter 4", "2023-03-24", 7.7, 10500, 43.0, Pattern.STEADY),
            new MovieProfile(7411, "Wonka", "2023-12-15", 7.1, 7400, 40.0, Pattern.STEADY),
            new MovieProfile(7412, "Killers of the Flower Moon", "2023-10-20", 7.4, 8100, 38.0, Pattern.STEADY),
            new MovieProfile(7413, "Guardians of the Galaxy Vol. 3", "2023-05-05", 7.9, 11200, 36.0, Pattern.STEADY),
            new MovieProfile(7414, "The Holdovers", "2023-10-27", 7.7, 4200, 33.0, Pattern.STEADY),
            new MovieProfile(7415, "Past Lives", "2023-06-02", 7.7, 3600, 31.0, Pattern.STEADY),
            new MovieProfile(7416, "Mission: Impossible - Dead Reckoning Part One", "2023-07-12", 7.5, 8900, 29.0, Pattern.STEADY),
            new MovieProfile(7417, "Elemental", "2023-06-16", 7.1, 5600, 27.0, Pattern.STEADY),
            new MovieProfile(7418, "No Hard Feelings", "2023-06-23", 6.6, 3200, 25.0, Pattern.STEADY),
            new MovieProfile(7419, "The Creator", "2023-09-29", 6.7, 4400, 23.0, Pattern.STEADY),
            new MovieProfile(7420, "Asteroid City", "2023-06-16", 6.5, 2800, 21.0, Pattern.STEADY)
    );

    public List<MovieEvent> nextBatch(long tick, Instant timestamp) {
        int phase = Math.floorMod(tick, CYCLE_LENGTH);
        return CATALOG.stream().map(profile -> profile.event(phase, tick, timestamp)).toList();
    }

    public int catalogSize() { return CATALOG.size(); }

    private enum Pattern { TREND, SURGE, RATING_STREAK, ALLEN_OVERLAP, STEADY }

    private record MovieProfile(int id, String title, String releaseDate, double rating,
                                int votes, double popularity, Pattern pattern) {
        MovieEvent event(int phase, long tick, Instant timestamp) {
            double currentRating;
            int currentVotes;
            double currentPopularity;
            switch (pattern) {
                case TREND -> {
                    currentRating = new double[]{7.7, 7.7, 7.9, 8.4, 8.2, 8.1, 7.9, 7.8}[phase];
                    currentVotes = new int[]{18_500, 18_560, 18_740, 18_980, 19_100, 19_180, 19_240, 19_310}[phase];
                    currentPopularity = new double[]{122, 123, 130, 138, 134, 132, 127, 126}[phase];
                }
                case SURGE -> {
                    currentRating = new double[]{7.0, 7.0, 7.1, 7.2, 7.3, 7.1, 7.0, 7.0}[phase];
                    currentVotes = votes + phase * 95;
                    currentPopularity = new double[]{110, 112, 152, 158, 160, 120, 116, 112}[phase];
                }
                case RATING_STREAK -> {
                    currentRating = new double[]{8.3, 8.4, 8.5, 8.6, 8.7, 7.9, 7.8, 7.9}[phase];
                    currentVotes = votes + phase * 120;
                    currentPopularity = popularity + POPULARITY_VARIATION[phase] * 2;
                }
                case ALLEN_OVERLAP -> {
                    currentRating = new double[]{7.7, 8.2, 8.4, 7.7, 7.7, 7.7, 7.7, 7.7}[phase];
                    currentVotes = votes + phase * 80;
                    currentPopularity = new double[]{94, 96, 48, 42, 40, 39, 41, 43}[phase];
                }
                case STEADY -> {
                    currentRating = Math.max(5.5, Math.min(8.6, rating + RATING_VARIATION[phase]));
                    currentVotes = votes + (int) (tick / CYCLE_LENGTH) * 8 + phase * 2;
                    currentPopularity = Math.max(1.0, popularity + POPULARITY_VARIATION[phase]);
                }
                default -> throw new IllegalStateException("Unexpected profile pattern: " + pattern);
            }
            return new MovieEvent(MovieEvent.TYPE, id, title, releaseDate, currentRating, currentVotes,
                    currentPopularity, timestamp);
        }
    }
}
