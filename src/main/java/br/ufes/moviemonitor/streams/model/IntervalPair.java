package br.ufes.moviemonitor.streams.model;

/** Par produzido pelo Inner Join: first vem do stream da esquerda, second do da direita. */
public record IntervalPair(WindowSummary first, WindowSummary second) {}
