# 03 — Arquitetura e topologias

## Base verificada no ZIP do Projeto 1
pom.xml: Java 17, kafka-clients 4.0.0, Jackson 2.19.2, JUnit 5.13.4. Compose: apache/kafka:4.3.1, três brokers, criação de tópicos com 3 partições/RF3. Não confundir versão do cliente com versão da imagem. MovieProducer consulta popularMovies; MovieEvent usa rating, timestamp e genres (nomes), não voteAverage, observedAt e genreIds. EventAnalyzer mantém HashMap e regra 2/3; DashboardState tem avaliação paralela conforme relatório Claude. Preservar compatibilidade deliberadamente. Não copiar .env real ou segredos.

## Componentes e implantação
```mermaid
flowchart TD
 T[TMDB] --> P[MovieProducer]
 S[MovieSimulator] --> I[Kafka: observações]
 P --> I
 I --> K[MovieStreamsProcessor]
 K <--> ST[State Stores e changelogs]
 K --> O[Kafka: eventos compostos]
 I --> D[DashboardServer]
 O --> D
 D --> W[Dashboard Web]
```
Diagrama lógico: I/O são pares de tópicos separados por ambiente, nunca um tópico misto. Uma imagem Java reutilizada, uma implementação Streams, instância por ambiente quando ambos ativos. Compose pode oferecer perfis real/sim ou configuração de modo; preferir executar apenas um na demonstração. Desativar EventAnalyzer, RatingConsumer, PopularityConsumer, ReleaseConsumer, ActionConsumer no fluxo padrão; preservar código legado se útil. Dashboard não decide CEP.

| Ambiente | Entrada | Saída | application.id proposto |
|---|---|---|---|
| Real | movie-events | movie-derived-events | movie-monitor-v2-live |
| Simulado | sim.movie-events | sim.movie-derived-events | movie-monitor-v2-sim |

3 partições, RF3, chave String movieId, JSON, mesmo particionador. Estados e consumer groups do dashboard separados. Changelog e repartition são tópicos internos, não novos tópicos de negócio. Configurar state.dir separado por instância, volume persistente se viável; recuperação por changelog. Verificar co-particionamento e serdes explicitamente.

## Contrato primitivo
MOVIE_UPDATE v2: eventId, eventType, schemaVersion, movieId, title, popularity, voteAverage, voteCount, releaseDate, genreIds, observedAt, source (TMDB/SIMULATION). observedAt ISO-8601 UTC; timestamp Kafka igual ao observado ou extractor equivalente. Campos legados rating/timestamp/genres: adaptar na fronteira, sem perder nomes de gênero existentes; genreIds podem ser lista vazia se indisponíveis, não inventar IDs. Data de lançamento pode ser ausente. Definir migração explícita: registros v1 podem ser normalizados somente se origem real e timestamp confiáveis; caso contrário rejeitar com log. Não misturar históricos v1 e simulação. IDs determinísticos por fonte, filme e instante. Saídas conforme 02.

## Fluxo lógico único
```mermaid
flowchart TD
 I[Source KStream] --> V[Filter e normalização]
 V --> A[Aggregate anterior S01]
 V --> H[Hopping 24h / 1h]
 V --> T[Tumbling 24h]
 A --> O1[S01]
 H --> P[POPULARITY_SURGE]
 H --> R[RATING_DECLINE]
 P --> O2[S02]
 P --> J5[Inner Join 24h]
 R --> J5
 J5 --> F5[Filter Overlaps]
 F5 --> O5[S05]
 T --> Q[POPULARITY_DECLINE]
 T --> G[POPULARITY_GROWTH]
 Q --> J3[Inner Join 7 dias]
 G --> J3
 J3 --> F3[Filter Before e recuperação]
 F3 --> O3[S03]
 O1 --> O[Sink eventos compostos]
 O2 --> O
 O3 --> O
 O5 --> O
```

## Topologias didáticas detalhadas
```mermaid
flowchart LR
 I[KStream] --> F[Filter] --> G[GroupByKey] --> A[Aggregate] --> K[KTable toStream] --> C[Filter] --> M[MapValues] --> O[S01]
```
S01: Filter valida; GroupByKey agrupa por filme; Aggregate mantém anterior e resultado da transição; KTable representa estado atualizado; toStream propaga mudanças; Filter seleciona confirmação atual; MapValues constrói saída. Sem janela porque comparação é consecutiva. Cache da agregação desligado para não coalescer confirmações. Rejeição não pode reemitir resultado anterior.

```mermaid
flowchart TD
 I[KStream validado] --> G[GroupByKey] --> W[Hopping 24h avanço 1h] --> A[Aggregate] --> S[Suppress] --> T[ToStream] --> K[SelectKey movieId] --> F[Filter regra híbrida] --> M[MapValues] --> O[S02]
```
S02: Hopping captura intervalos que atravessam fronteiras fixas; Aggregate mantém extremos por event-time e contagem distinta, mais R/V para S05; Suppress emite apenas finais; SelectKey remove chave Windowed preservando limites no valor. Não usar Count sozinho pois não calcula deltas.

```mermaid
flowchart TD
 I[KStream validado] --> G[GroupByKey] --> W[Tumbling 24h] --> A[Aggregate] --> S[Suppress] --> T[ToStream] --> K[SelectKey movieId]
 K --> D[Filter MapValues queda]
 K --> R[Filter MapValues crescimento]
 D --> J[Inner Join 7 dias]
 R --> J
 J --> F[Filter Before e recuperação] --> M[MapValues] --> O[S03]
```
S03: Tumbling não sobrepõe dias, reduz pares; classificação separa comportamentos; Join por chave e proximidade exige ambos; Filter verifica relação estrita e recuperação. Join não implementa Allen sozinho.

```mermaid
flowchart TD
 H[Resumo Hopping compartilhado] --> P[Filter MapValues crescimento]
 H --> R[Filter MapValues queda avaliação]
 P --> O2[S02]
 P --> J[Inner Join 24h]
 R --> J
 J --> F[Filter Overlaps] --> M[MapValues] --> O5[S05]
```
S05: mesma agregação de S02; Hopping permite intervalos parcialmente sobrepostos; Join combina comportamentos distintos; Filter verifica quatro extremidades. Não duplicar agregação. Os diagramas são conceituais: incluir adaptação de timestamp e repartition nos diagramas finais se presentes.

## Temporalidade e estado
| Ramo | Janela | Avanço | Grace agregação | Join |
|---|---|---|---|---|
| S01 | nenhuma | — | — | — |
| S02/S05 | 24h Hopping | 1h | 1h | S05 24h |
| S03 | 24h Tumbling | 24h | 1h | 7 dias |

Event-time observado, UTC. Stream-time avança com timestamps processados; relógio de parede não fecha janelas sozinho. Suppress até fechamento; buffer dimensionado para demonstração, não emitir cedo por limite de memória. Estado: anterior S01; agregados Hopping/Tumbling; buffers Suppress; stores de Join. Retenção de agregação >= tamanho + grace (proposta 48h); stores de Join conforme horizonte e grace da API. Não adicionar banco externo.

### Ajustes técnicos propostos, sujeitos a teste
- Após finalização, preservar limites observados e atribuir timestamp Kafka = fim observado antes de Join. Se DSL não permitir, usar pequena adaptação Processor API (somente timestamp), mantendo regras na DSL. Reparticionar com chave/serde corretos quando necessário; nomear stores e nós relevantes.
- Grace inicial de Join: 26h para ambos, hipótese conservadora para atraso de fechamento de janelas diárias e observações esparsas; não é garantia contra atrasos arbitrários. Join simétrico ±7d ou ±24h, seguido de Filter direcional. Validar fechamento, ordem de chegada e limite; ajustar grace apenas com evidência e registrar. Não ampliar horizonte de negócio.
- Deduplicação temporal: manter conjunto de timestamps distintos dentro da agregação (ou alternativa simples equivalente), além de primeira/última e contagem. Não alegar que apenas três campos bastam para dedup fora de ordem. S01 usa último timestamp. Identidade determinística e dedup de apresentação por eventId; exactly_once_v2 opcional, não substitui dedup da fonte. Se at-least-once, declarar possibilidade de repetição física.
- Simulação: execução limpa por reset explícito somente de recursos sim, ou nova identidade isolada de execução com limpeza de estado/tópicos correspondente. Não reutilizar timestamps antigos sobre estado anterior. Não apagar ambiente real.

## Produtor e dashboard
Produtor real: proposta inicial de universo estável de até 100 IDs descobertos na TMDB, coleta a cada 30min, ambos configuráveis; não são parâmetros aprovados individualmente nem medidos. Descoberta inicial por endpoints disponíveis; consultar detalhes dos IDs monitorados, respeitar 429 e falhas. Não exigir estratificação complexa. Simulador: passo 30min em event-time, ritmo real configurável, cenários determinísticos e registros adicionais válidos para avançar stream-time nas partições relevantes. Dashboard: adaptar HTTP existente, modo real/sim claramente visível, contagem de eventos lógicos, últimas observações, filtros por situação, evidências e intervalos. Não confundir eventos com filmes ou episódios. Estado de apresentação pode ser reconstruído por replay limitado dos tópicos; documentar se reinício perde histórico. Sem nova persistência externa.

## Fontes acadêmicas
Projeto2.pdf p.1–2; Aula5CEP .pdf p.14–19 (Allen e CEP); KafkaStreams_parte3 (1).pdf p.2–8 (tempo e janelas), p.22–25 (joins); KafkaStreams_parte2 (1).pdf (KTable e stateful); Aula6(KafkaStreams)-parte1.pdf (topologias/DSL). Topology.describe() após implementação é evidência, não substituir explicação conceitual.
