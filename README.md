# Movie Event Monitor 2.0

Projeto da disciplina Sistemas Orientados a Eventos (UFES). Monitora indicadores de filmes (popularidade, avaliação média e votos da TMDB) com Apache Kafka e detecta quatro situações de interesse por CEP com **Kafka Streams**:

| Situação | Evento | Técnica principal |
|---|---|---|
| S01 | `MOVIE_TRENDING` | Regra do Projeto 1 (2 de 3 indicadores sobem entre observações consecutivas); Aggregate com State Store |
| S02 | `POPULARITY_SURGE` | Hopping Window 24h / avanço 6h, Aggregate + Suppress |
| S03 | `MOVIE_RESURGENCE` | Tumbling Window 24h + Inner Join (7 dias) + Allen **Before** |
| S05 | `MOVIE_RECEPTION_DIVERGENCE` | Mesma Hopping da S02 + Inner Join (24h) + Allen **Overlaps** |

O dashboard web apenas apresenta os resultados; toda a detecção está no Kafka Streams. Documentação completa em [`docs/projeto-2/`](docs/projeto-2/) — o relatório de implementação é o [`08-IMPLEMENTATION-REPORT.md`](docs/projeto-2/08-IMPLEMENTATION-REPORT.md).

## Requisitos

Apenas **Docker** com Docker Compose. Java, Maven e os testes rodam dentro do build da imagem. A chave da TMDB só é necessária para o ambiente real.

## Ambientes

Há dois ambientes isolados (tópicos, `application.id`, estado e dashboard próprios). Use um perfil do Compose para escolher:

| Perfil | Fonte | Tópicos | Dashboard |
|---|---|---|---|
| `sim` | Simulador determinístico (filmes fictícios `[SIM]`) | `sim.movie-events` → `sim.movie-derived-events` | <http://localhost:8080> |
| `real` | TMDB Discover (até 5 páginas a cada 30 min) | `movie-events` → `movie-derived-events` | <http://localhost:8081> |

### Demonstração (ambiente simulado)

```bash
docker compose --profile sim up --build -d
```

Abra <http://localhost:8080>. O simulador publica 5 dias de observações (passos de 30 min em event-time) em cerca de 1 minuto e termina. Resultado esperado: **24 eventos compostos** — S01×1, S02×11, S03×1, S05×11 — e nenhum para o filme neutro.

Para repetir a demonstração do zero (apaga **somente** o ambiente simulado):

```bash
sh scripts/reset-sim.sh
docker compose --profile sim up -d
```

O ritmo é controlado por `SIMULATOR_STEP_DELAY_MS` no `.env` (padrão 250 ms por passo).

### Ambiente real (TMDB)

```bash
cp .env.example .env        # preencha TMDB_API_KEY
docker compose --profile real up --build -d
```

As regras com janela precisam de pelo menos 12 observações e 6 horas de dados por filme; com coleta a cada 30 minutos, no ambiente real só a S01 aparece nas primeiras horas.

## Containers

| Container | Função |
|---|---|
| `kafka-broker1..3` | Cluster Kafka (KRaft, 3 nós) |
| `topics-init` | Cria os quatro tópicos de negócio (3 partições, replicação 3) e termina |
| `movie-simulator` | `SyntheticMovieProducer`: cenários determinísticos (perfil `sim`) |
| `movie-producer` | `MovieProducer`: TMDB Discover (perfil `real`) |
| `movie-streams-sim` / `movie-streams-real` | `MovieStreamsApp`: a topologia Kafka Streams |
| `movie-dashboard-sim` / `movie-dashboard-real` | `DashboardServer`: interface web |

Os consumidores do Projeto 1 (`RatingConsumer`, `PopularityConsumer`, `ReleaseConsumer`, `EventAnalyzer`, `ActionConsumer`) foram desativados; o código permanece no repositório.

## Comandos úteis

```bash
docker compose --profile sim ps                    # estado dos containers
docker compose --profile sim logs -f streams-sim   # detecções e Topology.describe()
docker compose --profile sim down                  # para tudo, mantendo os dados
docker compose --profile sim --profile real down -v  # para tudo e apaga os dados do Kafka e o estado
```

## Testes

Os testes Java (JUnit 5 + `TopologyTestDriver`) rodam no build da imagem; se algum falhar, a imagem não é gerada. Para rodá-los sem subir o sistema:

```bash
docker build --target build .
```

O `.env` contém a chave da TMDB e não deve ser compartilhado nem enviado ao Git. Este produto usa a API da TMDB, mas não é endossado nem certificado pela TMDB.
