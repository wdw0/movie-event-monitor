#!/usr/bin/env sh

# Publica o mesmo filme duas vezes, com valores bem maiores na segunda.
# O id muda a cada execucao para que a primeira mensagem seja sempre a base de comparacao.
movie_id=$(( $(date +%s) % 100000000 + 900000000 ))
now=$(date -u +%Y-%m-%dT%H:%M:%SZ)

event() {
  printf '%s:{"eventType":"MOVIE_UPDATE","movieId":%s,"title":"Filme em Tendencia %s","releaseDate":"2026-01-01","rating":%s,"voteCount":%s,"popularity":%s,"timestamp":"%s","genres":["Science Fiction","Adventure"]}\n' \
    "$movie_id" "$movie_id" "$movie_id" "$1" "$2" "$3" "$now"
}

{
  event 6.0 100 50.0
  event 8.5 6000 900.0
} | docker compose exec -T broker1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-broker1:19092 \
  --topic movie-events \
  --property parse.key=true \
  --property key.separator=:

echo "Publicado: Filme em Tendencia $movie_id"
