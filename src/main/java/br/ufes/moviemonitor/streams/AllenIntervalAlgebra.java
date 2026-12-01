package br.ufes.moviemonitor.streams;

import br.ufes.moviemonitor.streams.model.MovieInterval;

/**
 * As duas relações de Allen usadas no projeto, sempre com comparações estritas.
 *
 * O Join só reúne candidatos próximos no tempo; é aqui que a relação temporal é de fato verificada.
 */
public final class AllenIntervalAlgebra {
    private AllenIntervalAlgebra() {}

    /** A before B: A termina estritamente antes de B começar (A.end &lt; B.start). Meets (igualdade) não conta. */
    public static boolean before(MovieInterval first, MovieInterval second) {
        return first.end().isBefore(second.start());
    }

    /** A overlaps B: A.start &lt; B.start &lt; A.end &lt; B.end. Exclui Equals, Meets, During e Overlapped-by. */
    public static boolean overlaps(MovieInterval first, MovieInterval second) {
        return first.start().isBefore(second.start())
                && second.start().isBefore(first.end())
                && first.end().isBefore(second.end());
    }
}
