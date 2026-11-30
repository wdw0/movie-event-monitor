package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.streams.model.MovieInterval;

/** The Allen "overlaps" relation: A starts first, intersects B, then ends first. */
public final class AllenIntervalAlgebra {
    private AllenIntervalAlgebra() {}

    public static boolean overlaps(MovieInterval first, MovieInterval second) {
        return first.start().isBefore(second.start())
                && second.start().isBefore(first.end())
                && first.end().isBefore(second.end());
    }
}
