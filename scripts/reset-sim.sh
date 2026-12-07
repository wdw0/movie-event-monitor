#!/usr/bin/env sh
# Reinicia SOMENTE o ambiente simulado para repetir a demonstração do zero.
# Nunca toca nos tópicos reais (movie-events, movie-derived-events), no application.id real
# (movie-monitor-v2-live) nem no volume streams-real-state. Os brokers precisam estar no ar.
#
# Uso: sh scripts/reset-sim.sh        e depois: docker compose --profile sim up -d
set -eu
cd "$(dirname "$0")/.."

BS=broker1:19092,broker2:19092,broker3:19092
KAFKA_BIN="docker compose exec -T broker1 /opt/kafka/bin"
PROJECT=$(docker compose config 2>/dev/null | sed -n 's/^name: //p')

echo "1/5 Parando serviços do ambiente simulado"
docker compose --profile sim stop simulator streams-sim dashboard-sim
docker compose --profile sim rm -f simulator streams-sim dashboard-sim

echo "2/5 Resetando a aplicação Kafka Streams movie-monitor-v2-sim (offsets e tópicos internos)"
$KAFKA_BIN/kafka-streams-application-reset.sh --bootstrap-server "$BS" \
  --application-id movie-monitor-v2-sim --input-topics sim.movie-events --force
$KAFKA_BIN/kafka-consumer-groups.sh --bootstrap-server "$BS" --delete --group movie-dashboard-sim 2>/dev/null || true

echo "3/5 Recriando os tópicos sim.movie-events e sim.movie-derived-events"
for t in sim.movie-events sim.movie-derived-events; do
  $KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BS" --delete --topic "$t" --if-exists
done
attempt=0
while $KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BS" --list | grep -q '^sim\.movie-'; do
  attempt=$((attempt + 1))
  [ "$attempt" -ge 30 ] && { echo "Topics were not deleted in time" >&2; exit 1; }
  sleep 1
done
for t in sim.movie-events sim.movie-derived-events; do
  $KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BS" --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 3 --config retention.ms=-1
done

echo "4/5 Apagando o estado local do Kafka Streams simulado"
docker volume rm -f "${PROJECT}_streams-sim-state" >/dev/null

echo "5/5 Pronto. Inicie a demonstração com: docker compose --profile sim up -d"
