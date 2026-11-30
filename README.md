# Movie Event Monitor

Este projeto acompanha atualizações de filmes com Apache Kafka. Os eventos podem vir da API do TMDB ou de um gerador de demonstração com 24 títulos conhecidos e métricas artificiais. O gerador atualiza cada filme a cada cinco segundos. Consumidores independentes analisam os eventos, e o Kafka Streams identifica tendências e outros padrões em tempo real. Um dashboard mostra o catálogo e os alertas.

## O que o sistema detecta

- Avaliações altas, popularidade alta e filmes vistos pela primeira vez.
- Tendência quando as métricas do filme aumentam entre observações.
- Aumento de popularidade, sequência de avaliações altas e sobreposição temporal entre alta popularidade e alta avaliação.

O último padrão usa a relação `OVERLAPS` da álgebra de Allen. As regras de fluxo usam filtros, mapeamento, agregações e janelas temporais.

## Requisitos

Apenas **Docker** com Docker Compose (Linux, macOS ou Windows). Não é preciso instalar Java, JDK ou Maven: a compilação e os testes Java acontecem dentro do build da imagem Docker. A chave da API do TMDB só é necessária para usar o producer do TMDB; o gerador sintético funciona sem ela.

## Como rodar

Na raiz do projeto, crie o `.env`:

```bash
cp .env.example .env
```

No Windows (PowerShell), use `Copy-Item .env.example .env`.

Compile e suba tudo:

```bash
docker compose up --build
```

O build compila o projeto e roda os testes Java; se algum teste falhar, a imagem não é gerada. Quando os containers estiverem no ar, abra <http://localhost:8080>. O dashboard mostra os filmes acompanhados, suas métricas, o estado do cluster e dos grupos de consumidores e os sinais recentes do Kafka Streams.

### Fonte de eventos

A fonte é escolhida por `COMPOSE_PROFILES` no `.env`. Use apenas uma fonte por vez para evitar duplicar dados.

- `COMPOSE_PROFILES=synthetic` (padrão): sobe o `SyntheticMovieProducer`, que publica observações a cada `SYNTHETIC_INTERVAL_MS`.
- `COMPOSE_PROFILES=tmdb`: sobe o `MovieProducer`, que consulta até `TMDB_PAGES` páginas do TMDB a cada `POLL_INTERVAL_MS` (cada página fornece até 20 filmes). Preencha `TMDB_API_KEY`.

Os limites para alertas, tendências e janelas do Kafka Streams também estão no `.env`. Depois de editar o `.env`, aplique as mudanças com:

```bash
docker compose up -d --force-recreate --remove-orphans
```

## Containers

Cada componente roda em um container próprio, todos na rede do Docker Compose. Os componentes Java usam a mesma imagem (`movie-monitor`); só muda a classe principal.

| Container | Função |
|---|---|
| `kafka-broker1`, `kafka-broker2`, `kafka-broker3` | Cluster Kafka (KRaft, 3 nós) |
| `topics-init` | Cria os tópicos `movie-events` e `movie-derived-events` (3 partições, replicação 3) e termina |
| `movie-synthetic-producer` | `SyntheticMovieProducer`: gera eventos de demonstração (perfil `synthetic`) |
| `movie-producer` | `MovieProducer`: consulta o TMDB e publica eventos (perfil `tmdb`) |
| `movie-rating`, `movie-popularity`, `movie-release` | Consumers que detectam avaliação alta, popularidade alta e filme novo |
| `movie-streams` | `MovieStreamsApp`: Kafka Streams que detecta tendências e padrões e publica alertas em `movie-derived-events` |
| `movie-action` | `ActionConsumer`: reage aos alertas derivados |
| `movie-dashboard` | `DashboardServer`: interface web em `http://localhost:8080` |

Os grupos de consumidores são independentes e acompanham seus próprios offsets.

**Comunicação entre containers.** Dentro da rede do Compose, os componentes Java acessam o Kafka pelo listener interno `broker1:19092,broker2:19092,broker3:19092`, configurado no próprio `docker-compose.yml`. O valor de `KAFKA_BOOTSTRAP_SERVERS` do `.env` (`localhost:9092,...`) só vale para quem acessa os brokers a partir da máquina local. Os serviços só iniciam depois que os brokers estão saudáveis e os tópicos foram criados.

## Comandos úteis

```bash
docker compose ps                    # estado dos containers
docker compose logs -f streams       # logs de um componente (ex.: synthetic-producer, streams, dashboard)
docker compose restart streams       # reinicia um componente
docker compose down                  # para tudo, mantendo os dados do Kafka
docker compose down -v               # para tudo e apaga os dados do Kafka (volumes)
```

- Os brokers também ficam acessíveis pela máquina local em `localhost:9092`, `localhost:9094` e `localhost:9096`.
- No perfil `tmdb`, se `TMDB_API_KEY` estiver vazia, o producer encerra após 5 tentativas. Preencha a chave e rode `docker compose up -d --force-recreate producer`.
- Depois de alterar o código-fonte, refaça o build com `docker compose up --build`.

## Testes

Os testes Java (JUnit) rodam automaticamente no build da imagem. Para rodá-los sem subir o sistema:

```bash
docker build --target build .
```

O arquivo `.env` pode conter a chave da API e não deve ser compartilhado ou enviado ao Git.
